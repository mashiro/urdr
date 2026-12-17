"""Validate the dense Pull campaign and compare adjacent paired arms."""
import json
import sys
from pathlib import Path

from dense_profile import require


def parse(lines):
    require(lines and lines[-1] == "PASS", "unfinished suite")
    forward = "UF1 UW1 HF1 HW1 HF2 HW2 UF2 UW2".split()
    expected = []
    for rate in (32, 512):
        modes = forward + forward[::-1]
        if rate == 512:
            modes += "MF2 MW2 MW2 MF2".split()
        expected.extend((f"w{rate:03}{i:02}{mode}", rate) for i, mode in enumerate(modes))
    arms = [json.loads(line[4:]) for line in lines if line.startswith("ARM ")]
    require([(a["ID"], a["Rate"]) for a in arms] == expected, "order")
    audits, replay = [], []
    for a in arms:
        key, ok = a["ID"], a["OK"]
        layout, mode, count = key[-3:]
        require(not any(a["Widths"]) and not any(a["QueueUS"]), key)
        require(ok + a["SkippedBusy"] + a["SkippedLate"] == a["Slots"] == a["Rate"] * 8
                and not a["Errors"] and 0 < ok and 0 <= a["InWindow"] <= ok, key)
        require(a["Attempts"] == ok + a["Conflicts"] and not a["Other"], key)
        replay.append(f"REPLAY {key} {ok}")
        require(set(a["Names"]) == {key + str(i) for i in range(int(count))}, key)
        for name, s in a["Names"].items():
            scans, fallback = s["Scans"], s["Fallbacks"]
            require(s["Delivered"] == s["Acked"] == ok and not s["Failures"], name)
            require(0 <= s["AckInWindow"] <= ok - s["Behind"] <= ok, name)
            require(scans >= s["Pulls"] and s["Pulls"] - s["Empty"] == s["Acks"]
                    and 0 < s["Checked"] <= s["Gets"] // 2, name)
            if mode == "W":
                require(s["Empty"] <= fallback <= scans and s["Gets"] == 16*scans + 112*fallback, name)
            else:
                require(not fallback and s["Gets"] == 128*scans, name)
            if layout == "M":
                require(min(s["ColdHalf"]) > 0 and sum(s["ColdHalf"]) <= s["Cold"] <= 64
                        and s["ColdMaxUS"] > 0, name)
            else:
                require(not s["Cold"] and s["ColdHalf"] == [0, 0], name)
            lanes = {"U": 64, "H": 1, "M": 2}[layout]
            audits.append(f"AUDIT {name} {ok} {2 * ok} {lanes}")
    require(replay == [line for line in lines if line.startswith("REPLAY ")], "replay")
    require(sorted(audits) == sorted(line for line in lines if line.startswith("AUDIT ")), "audit")
    return arms


def failures(full, window):
    reasons = []
    if window["OK"] < full["OK"] or window["Errors"] > full["Errors"]:
        reasons.append("admission")
    for p, f, w in zip((95, 99), full["ScheduledUS"], window["ScheduledUS"]):
        if w > f:
            reasons.append(f"write{p}")
    key = full["ID"]
    busy = key[1:4] == "512" and key[-3] == "U"

    def subscribers(arm):
        return [arm["Names"][name] for name in sorted(arm["Names"])]

    for i, (base, trial) in enumerate(zip(subscribers(full), subscribers(window))):
        if busy and 2 * trial["Gets"] * full["OK"] > base["Gets"] * window["OK"]:
            reasons.append(f"gets{i}")
        limit = 85 if busy else 100
        if (busy or key[-3] == "H") and 100 * trial["LagUS"][0] > limit * base["LagUS"][0]:
            reasons.append(f"lag{i}")
    return reasons


def report(arms):
    print("Arm OK in-window late busy errors write95/99_ms drain_ms")
    for a in arms:
        print(a["ID"], a["OK"], a["InWindow"], a["SkippedLate"], a["SkippedBusy"],
              a["Errors"], pair(a["ScheduledUS"]), a["DrainMS"])
    print("Name Gets delivered Gets/event empty scans fallback% Pull95/99_ms "
          "ACK95/99_ms lag95/99_ms behind cold halves cold_max_ms")
    for a in arms:
        for name, s in sorted(a["Names"].items()):
            print(name, s["Gets"], s["Delivered"], round(s["Gets"]/s["Delivered"], 2),
                  s["Empty"], s["Scans"], round(100*s["Fallbacks"]/s["Scans"], 2),
                  pair(s["PullUS"]), pair(s["AckUS"]), pair(s["LagUS"]), s["Behind"],
                  s["Cold"], s["ColdHalf"], s["ColdMaxUS"]/1000)
    for left, right in zip(arms[::2], arms[1::2]):
        full, window = sorted((left, right), key=lambda a: a["ID"][-2])
        print(full["ID"], window["ID"], ", ".join(failures(full, window)) or "pass")


def pair(values):
    return "/".join(f"{x/1000:.3f}" for x in values)


if __name__ == "__main__":
    report(parse(Path(sys.argv[1]).read_text().splitlines()))
