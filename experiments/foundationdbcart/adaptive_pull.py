"""Check adaptive Pull evidence and compare matched triples."""
import json
from pathlib import Path
import sys

from dense_profile import require
from dense_pull import failures, pair

SEQUENCES = {"X": "UHU", "Y": "HUH"}
PHASE_US = 8_000_000


def settling(layout, switches):
    """Time to the final uninterrupted desired mode within each phase."""
    full = False
    result = []
    for i, target in enumerate(SEQUENCES[layout]):
        start = i * PHASE_US
        last = start
        for t in switches:
            if start <= t < start + PHASE_US:
                full = not full
                last = t
        result.append(last - start if full == (target == "H") else None)
    return result


def gates(base, trial):
    reasons = failures(base, trial)
    key = trial["ID"]
    layout = key[-3]
    if key[-2] == "A":
        for i, name in enumerate(sorted(trial["Names"])):
            s = trial["Names"][name]
            if layout == "H" and trial["Rate"] == 512 and 100*s["Fallbacks"] >= s["Scans"]:
                reasons.append(f"fallback{i}")
            if layout in SEQUENCES:
                delays = settling(layout, s["SwitchUS"] or [])
                if any(t is None or t > 1_000_000 for t in delays):
                    reasons.append(f"switch{i}")
    return reasons


def expected():
    for rate in (32, 512):
        cases = ["U1", "H1", "H2", "U2"]
        if rate == 512:
            cases += ["M2", "X2", "Y2"]
        order = [x + m + n for x, n in cases for m in "FWA"]
        for i, label in enumerate(order + order[::-1]):
            yield f"a{rate:03}{i:02}{label}", rate


def parse(lines, seconds=8):
    require(lines and lines[-1] == "PASS", "unfinished suite")
    arms = [json.loads(line[4:]) for line in lines if line.startswith("ARM ")]
    require([(a["ID"], a["Rate"]) for a in arms] == list(expected()), "order")
    audits, replay = [], []
    for a in arms:
        key, ok, rate = a["ID"], a["OK"], a["Rate"]
        layout, mode, count = key[-3:]
        require(not any(a["Widths"]) and not any(a["QueueUS"]), key)
        require(0 < ok and 0 <= a["InWindow"] <= ok and not a["Errors"]
                and not a["Other"] and a["Attempts"] == ok + a["Conflicts"], key)
        phases = a["Phases"]
        require(len(phases) == len(SEQUENCES.get(layout, layout)), key)
        require(a["Slots"] == rate * seconds * len(phases), key)
        for p in phases:
            require(p["OK"] + p["Late"] + p["Busy"] == rate * seconds and p["OK"] > 0, key)
        for field, total in (("Late", "SkippedLate"), ("Busy", "SkippedBusy"), ("OK", "OK")):
            require(sum(p[field] for p in phases) == a[total], key)
        replay.append(f"REPLAY {key} {ok}")
        require(set(a["Names"]) == {key + str(i) for i in range(int(count))}, key)
        for name, s in a["Names"].items():
            require(s["Delivered"] == s["Acked"] == ok and not s["Failures"], name)
            require([p["Acked"] for p in s["Phases"]] == [p["OK"] for p in phases], name)
            require(0 <= s["AckInWindow"] <= ok - s["Behind"] <= ok, name)
            scans, fallback, full = s["Scans"], s["Fallbacks"], s["Full"]
            switches = s["SwitchUS"] or []
            require(scans >= s["Pulls"] and s["Pulls"] - s["Empty"] == s["Acks"]
                    and 0 < s["Checked"] <= s["Gets"] // 2, name)
            require(0 <= full <= scans and 0 <= fallback <= scans-full
                    and s["Gets"] == 16*scans + 112*(full+fallback), name)
            require(0 <= s["FullHits"] <= min(full, s["Hits"]) and s["Hits"] <= s["Acks"]
                    and s["Hits"] - s["FullHits"] <= scans-full-fallback, name)
            require(switches == sorted(switches) and len(switches)*4 <= s["Pulls"], name)
            if mode != "A":
                require(not switches and full == (scans if mode == "F" else 0), name)
            if layout == "M":
                require(min(s["ColdHalf"]) > 0 and sum(s["ColdHalf"]) <= s["Cold"] <= rate*seconds//64
                        and s["ColdMaxUS"] > 0, name)
            else:
                require(not s["Cold"] and s["ColdHalf"] == [0, 0], name)
            lanes = {"H": 1, "M": 2}.get(layout, min(rate*seconds, 64))
            audits.append(f"AUDIT {name} {ok} {2 * ok} {lanes}")
    require(replay == [line for line in lines if line.startswith("REPLAY ")], "replay")
    require(sorted(audits) == sorted(line for line in lines if line.startswith("AUDIT ")), "audit")
    return arms


def report(arms):
    print("Arm OK in-window late busy errors attempts conflicts write95/99_ms drain_ms")
    for a in arms:
        print(a["ID"], a["OK"], a["InWindow"], a["SkippedLate"], a["SkippedBusy"],
              a["Errors"], a["Attempts"], a["Conflicts"], pair(a["ScheduledUS"]), a["DrainMS"])
    print("Name delivered Gets/event scans full fallbacks fallback% empty hits full_hits "
          "pull95/99_ms ack95/99_ms lag95/99_ms behind cold halves cold_max_ms switches times_ms")
    for a in arms:
        for name, s in sorted(a["Names"].items()):
            switches = s["SwitchUS"] or []
            print(name, s["Delivered"], round(s["Gets"]/s["Delivered"], 2),
                  s["Scans"], s["Full"], s["Fallbacks"], round(100*s["Fallbacks"]/s["Scans"], 3),
                  s["Empty"], s["Hits"], s["FullHits"], pair(s["PullUS"]), pair(s["AckUS"]),
                  pair(s["LagUS"]), s["Behind"], s["Cold"], s["ColdHalf"], s["ColdMaxUS"]/1000,
                  len(switches), [t/1000 for t in switches])
    print("Arm phase OK late busy write95/99_ms lag95/99_ms_per_name settle_ms_per_name")
    for a in arms:
        layout = a["ID"][-3]
        if layout not in SEQUENCES:
            continue
        for i, p in enumerate(a["Phases"]):
            lag, delays = [], []
            for _, s in sorted(a["Names"].items()):
                lag.append(pair(s["Phases"][i]["LagUS"]))
                if a["ID"][-2] == "A":
                    us = settling(layout, s["SwitchUS"] or [])[i]
                    delays.append(us/1000 if us is not None else "never")
            print(a["ID"], SEQUENCES[layout][i], p["OK"], p["Late"], p["Busy"],
                  pair(p["WriteUS"]), *lag, *delays)
    print("Base candidate failed_gates")
    previous = {}
    for i in range(0, len(arms), 3):
        block = {a["ID"][-2]: a for a in arms[i:i+3]}
        base = block["F"]
        for m in "WA":
            print(base["ID"], block[m]["ID"], ",".join(gates(base, block[m])) or "pass")
        key = base["Rate"], base["ID"][-3::2]
        if key in previous:
            first = previous[key]
            print("F drift", first["ID"], base["ID"], "delta_OK", base["OK"] - first["OK"],
                  "delta_write_ms", pair([x-y for x, y in zip(base["ScheduledUS"], first["ScheduledUS"])]),
                  "delta_lag95_ms", *[(x["LagUS"][0]-y["LagUS"][0])/1000 for x, y in zip(
                      base["Names"].values(), first["Names"].values())])
        previous[key] = base


if __name__ == "__main__":
    report(parse(Path(sys.argv[1]).read_text().splitlines()))
