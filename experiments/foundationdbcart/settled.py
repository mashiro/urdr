from datetime import datetime
import json
import sys
from pathlib import Path

import history
from variance import pressure

WARM = 50


def check_time(observed, target, tolerance):
    if not abs(observed-target) <= tolerance:
        raise ValueError((observed, target, tolerance))


def status_fields(status):
    client = status.get("client", {}).get("database_status", {})
    cluster = status.get("cluster", {})
    data = cluster.get("data", {})
    state = data.get("state", {})
    moving = data.get("moving_data", {})
    available = client.get("available")
    full = cluster.get("full_replication")
    queued, flight = moving.get("in_queue_bytes"), moving.get("in_flight_bytes")
    ready = (available is True and full is True and state.get("healthy") is True
             and state.get("name") == "healthy" and queued == flight == 0)
    return dict(available=available, full=full, state=state.get("name"),
                healthy=state.get("healthy"), queued=queued, flight=flight,
                logical=data.get("total_kv_size_bytes"), ready=ready)


def monitor(lines):
    edges = [i for i, line in enumerate(lines) if line.endswith("Z")]
    readings = []
    for i, end in zip(edges, edges[1:]+[len(lines)]):
        row = lines[i:end]
        stamp = datetime.fromisoformat(row[0]).timestamp()
        cpu = [int(s.split()[1]) for s in row if s.startswith("usage_usec ")]
        psi = [int(s.split("total=")[1]) for s in row if s.startswith("some ")]
        throttle = [int(s.split()[1]) for s in row if s.startswith("nr_throttled ")]
        assert len(psi) == 3 and 1 <= len(cpu) == len(throttle) <= 2
        if len(cpu) == 2:
            readings.append((stamp, *cpu, *throttle, *psi))
    assert readings
    for a, b in zip(readings, readings[1:]):
        assert all(x <= y for x, y in zip(a, b))
    return readings


def coverage(path, lines):
    samples = monitor(path.with_suffix(".monitor").read_text().splitlines())
    print("VM sample count and largest gap s", len(samples),
          max(b[0]-a[0] for a, b in zip(samples, samples[1:])))
    group = "seed"
    for line in lines:
        if line.startswith(("SURVEY ", "GROUP ")):
            group = line.split()[1]
        if line.startswith("STATE process new "):
            start = int(line.split()[3])/1e6
        if line.startswith(("STATE process done ", "STATE a40003UF2 closed ")):
            end = int(line.split()[3])/1e6
            left = max(s for s in samples if s[0] <= start)
            right = min(s for s in samples if s[0] >= end)
            print("VM", group, *(int(y-x) for x, y in zip(left, right)))
        if line.startswith("ARM "):
            a = json.loads(line[4:])
            print("ARM_TOTAL", group, a["ID"], a["Slots"], a["OK"],
                  a["SkippedLate"], a["SkippedBusy"], a["Conflicts"],
                  *a["StartUS"], *a["ScheduledUS"],
                  *(x for n in "01" for x in a["Names"][a["ID"]+n]["LagUS"]))


def survey(path):
    print("GUARDS", *pressure(path.with_suffix(".monitor").read_text().splitlines()))
    text = path.read_text()
    coverage(path, text.splitlines())
    seed, fresh, retained = text.split("SURVEY ")
    print("SEED", history.process(seed.splitlines(), "seed", 0))
    assert retained.rstrip().endswith("SURVEY_COMPLETE")
    for group, body in zip("FR", (fresh, retained)):
        assert body.startswith(group+"\n")
        probes = body.split("\nPROBE ")[1:]
        assert len(probes) == 8
        for probe in probes:
            label, raw = probe.split("\n", 1)
            key, start = label.split()
            assert key == group
            status, end = raw.split("ENDPROBE ")
            fields = status_fields(json.loads(status[status.index("{"):]))
            print(group, start, end.split()[0], json.dumps(fields))


def gap(closed_us, start_us):
    seconds = (start_us-closed_us)/1e6
    check_time(seconds, 7.05, .15)
    return seconds


def verify_status(lines, warm):
    probes = {}
    for line in lines:
        if not line.startswith("STATUS "):
            continue
        _, stage, left, right, raw = line.split(maxsplit=4)
        fields = status_fields(json.loads(raw))
        start, end = int(left)/1000, int(right)/1000
        print("PROBE", stage, start, end, json.dumps(fields))
        if not fields["ready"] or stage in probes or not 0 <= end-start <= 2:
            raise ValueError(stage)
        probes[stage] = start, end
    if list(probes) != ["pre0", "pre1", "afterWarm", "afterScore"]:
        raise ValueError(probes)
    check_time(probes["pre0"][0], warm-8, .2)
    check_time(probes["pre1"][0], warm-3, .2)
    if probes["pre1"][1] >= warm or probes["afterWarm"][1] >= warm+8:
        raise ValueError(probes)


def timing(lines, warm):
    ages = {}
    starts = []
    for line in lines:
        if line.startswith("AGE "):
            _, name, ms, stamp = line.split()
            if name in ages:
                raise ValueError(name)
            ages[name] = int(ms)/1000, int(stamp)
        if line.startswith("STATE a12800YF2 closed "):
            closed = int(line.split()[3])
        if line.startswith("START "):
            _, name, day, clock, zone, _ = line.split()
            starts.append(name)
            start = datetime.fromisoformat(day+"T"+clock+zone).timestamp()
            age, stamp = ages[name]
            check_time(start, stamp/1e6, .005)
            if name == "a12800YF2":
                check_time(age, warm, .2)
                print("WARM", age)
            else:
                check_time(age, warm+13.25, .5)
                print("SCORE", age, "gap", gap(closed, round(start*1e6)))
    if starts != list(ages) or list(ages) != ["a12800YF2", "a12801YF2"]:
        raise ValueError(ages)


def campaign(path):
    # Require the entire schedule to qualify before emitting any score.
    lines = path.read_text().splitlines()
    starts = [i for i, line in enumerate(lines) if line.startswith("GROUP ")]
    history.check_order("".join(lines[i].split()[1] for i in starts))
    for index, (left, right) in enumerate(zip(starts, starts[1:]+[len(lines)]), 1):
        print("CHECK", index, lines[left])
        trial = lines[left:right]
        verify_status(trial, WARM)
        timing(trial, WARM)
    coverage(path, lines)
    history.campaign(path)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    mode, log = sys.argv[1:]
    {"survey": survey, "campaign": campaign}[mode](Path(log))
