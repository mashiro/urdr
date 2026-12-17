"""Analyze observed uniform deliveries and control admission to a single retry."""
import subprocess
import sys
import time


def quiet_start(start, now, psi):
    if psi >= 1:
        return None
    return now if start is None else start


def lap(lanes):
    return len(lanes) == 65 and all((a+1) % 64 == b for a, b in zip(lanes, lanes[1:]))


def read(*args):
    return subprocess.check_output(args, text=True, timeout=5).strip()


def watch():
    cid = read("docker", "run", "--pull=never", "--network", "none", "-d",
               "--memory=64m", "--cpus=0.25", "urdr-fdb748", "sleep", "650")
    try:
        start = time.monotonic()
        since = previous = None
        while time.monotonic()-start < 599:
            disk = int(read("df", "-Pk", ".").splitlines()[1].split()[3])
            free = int(read("memory_pressure", "-Q").split()[-1].rstrip("%"))
            vm = read("docker", "exec", cid, "bash", "-ec", """
                grep MemAvailable /proc/meminfo
                grep '^full ' /proc/pressure/memory
                df -Pk /
            """).splitlines()
            avail = int(vm[0].split()[1])
            psi = float(vm[1].split()[1].split("=")[1])
            space = int(vm[-1].split()[3])
            now = time.monotonic()-start
            if previous is not None and now-previous > 4:
                since = None
            previous = now
            since = quiet_start(since, now, psi)
            span = 0 if since is None else now-since
            print(time.strftime("%FT%TZ", time.gmtime()), round(now, 3), disk, free,
                  avail, space, psi, round(span, 3), flush=True)
            if min(disk, space) < 13631488 or free < 15 or avail < 1048576 or not 0 <= psi < 5:
                raise SystemExit("GUARD")
            if now <= 600 and span >= 60:
                print("ADMIT", flush=True)
                return
            time.sleep(min(2, max(0, 599-now)))
        raise SystemExit("TIMEOUT")
    finally:
        subprocess.run(["docker", "rm", "-fv", cid], check=True)


def components(batch):
    a, b, c, d, e, f = batch
    return [b-a, d-c, f-e, c-b+e-d]


def windows(batches, lanes, i):
    if i < 64:
        return None
    return batches[i][0]-batches[i-64][0], lap(lanes[i-64:i+1])


def sweep(batches, lanes, i):
    # Include the delivering batch. No return to the first lane is required.
    if i < 63 or not lap([*lanes[i-63:i+1], lanes[i-63]]):
        return None
    segment = batches[i-63:i+1]
    sums = list(map(sum, zip(*(components(b) for b in segment))))
    return [*sums, segment[-1][-1]-segment[0][0]-sum(sums)]


def decompose(row, name, batches):
    from event_timing import occupied, turns
    start = row["batch"+name][0]
    commit = row["commit"]
    prior = occupied(commit, start, batches)
    own = components(row["batch"+name])
    lag = sum(row[name])
    assert sum(prior) + sum(own) + row[name][0] + min(0, start-commit) == lag
    return dict(count=turns(commit, start, batches), prior=prior, own=own, lag=lag,
                record=row[name][0], overlap=min(0, start-commit))


def ms(ns):
    return round(ns/1e6, 3)


def summarize(trial, name, tag, events):
    from statistics import median
    prefix = trial, name, tag
    print("COHORT", *prefix, len(events))
    for key in ("lag", "count", "record", "overlap", "prior", "own"):
        values = [e[key] for e in events]
        columns = list(zip(*values)) if isinstance(values[0], list) else [values]
        scale = float if key == "count" else ms
        print(key, "median", *(scale(median(c)) for c in columns),
              "mean", *(scale(sum(c)/len(c)) for c in columns))
    sweeps = [e["sweep"] for e in events if e["sweep"]]
    print("SWEEP", *prefix, len(sweeps),
          *([ms(median(map(sum, sweeps))), *(ms(sum(c)/len(c)) for c in zip(*sweeps))]
            if sweeps else []))
    for strict in (False, True):
        selected = [e for e in events if e["window"] and (not strict or e["window"][1])]
        spans = [e["window"][0] for e in selected]
        starts = {e["batch"][0] for e in selected}
        print("LAP" if strict else "WINDOW64", *prefix, len(spans), len(starts),
              *([ms(min(spans)), ms(median(spans)), ms(max(spans))] if spans else []))
        if spans:
            print("MEAN64", *(ms(sum(c)/len(spans)) for c in zip(*(e["parts"] for e in selected))))


def uniform(trial, rows, name):
    import base64
    from event_timing import split_tail
    batches = sorted({r["batch"+name] for r in rows.values()})
    assert all(a[-1] <= b[0] for a, b in zip(batches, batches[1:]))
    by_batch = {}
    eligible = {}
    for key, row in rows.items():
        batch = row["batch"+name]
        lane = int(base64.urlsafe_b64decode(row["pos"].split(".")[-1]+"==").split(b":")[0])
        assert by_batch.setdefault(batch, lane) == lane
        if 1024 <= row["slot"] < 2048:
            assert lane == row["slot"] % 64
            eligible[key] = row
    lanes = [by_batch[b] for b in batches]
    indexes = {b: i for i, b in enumerate(batches)}
    # Exclude windows containing grants outside the scheduled uniform set.
    uniform_batches = {r["batch"+name] for r in eligible.values()}
    mixed = {r["batch"+name] for r in rows.values() if not 1024 <= r["slot"] < 2048}
    excluded = set(batches) - uniform_batches | mixed
    ranked = split_tail([(r["lag"+name], k) for k, r in eligible.items()])
    for tag, subset in zip(("tail", "rest"), ranked):
        events = []
        for _, key in subset:
            row = eligible[key]
            batch = row["batch"+name]
            i = indexes[batch]
            event = decompose(row, name, batches)
            event["batch"] = batch
            event["sweep"] = sweep(batches, lanes, i)
            if event["sweep"] and excluded.intersection(batches[i-63:i+1]):
                event["sweep"] = None
            event["window"] = windows(batches, lanes, i)
            if event["window"] and excluded.intersection(batches[i-64:i+1]):
                event["window"] = None
            if event["window"]:
                sums = list(map(sum, zip(*(components(b) for b in batches[i-64:i]))))
                gap = event["window"][0]-sum(sums)
                assert gap >= 0
                event["parts"] = [*sums, gap]
            events.append(event)
            if tag == "tail":
                w = event["window"]
                print("EVENT", trial, name, key, row["pos"], event["count"], ms(event["lag"]),
                      *(map(ms, event["prior"])), *(map(ms, event["own"])),
                      (ms(w[0]), w[1]) if w else None,
                      ms(sum(event["sweep"])) if event["sweep"] else None)
        summarize(trial, name, tag, events)


def report(path):
    from pathlib import Path
    import json
    from event_timing import validate
    trial = 0
    for line in Path(path).read_text().splitlines():
        if line.startswith("GROUP "):
            trial += 1
        if line.startswith("ARM "):
            arm = json.loads(line[4:])
        if line.startswith("EVENTS "):
            rows = validate(json.loads(line[7:]), arm)
            for name in "01":
                uniform(trial, rows, name)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    if sys.argv[1:] == ["watch"]:
        watch()
    else:
        report(sys.argv[1])
