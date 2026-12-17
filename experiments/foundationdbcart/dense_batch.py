"""Check the fixed dense batching campaign and print paired comparisons."""
import json
import sys
from pathlib import Path

from dense_profile import require


def parse(lines, widths_only=False):
    require(lines and lines[-1] == "PASS", "unfinished run")
    order = ["UD", "UB", "HD", "HB"]
    rates = (32, 512)
    if widths_only:
        order = ["UD", "US", "UB", "HD", "HS", "HB"]
        rates = (512,)
    labels = [mode + count for count in "12" for mode in order + order[::-1]]
    expected = [(f"b{rate:03}{i:02}{label}", rate) for rate in rates
                for i, label in enumerate(labels)]
    arms = [json.loads(line[4:]) for line in lines if line.startswith("ARM ")]
    require([(a["ID"], a["Rate"]) for a in arms] == expected, "order")
    evidence = []
    for a in arms:
        key, ok = a["ID"], a["OK"]
        require(ok + a["Errors"] + a["SkippedLate"] + a["SkippedBusy"]
                == a["Slots"] == a["Rate"] * 8, key)
        require(0 < ok and 0 <= a["InWindow"] <= ok, key)
        widths = a["Widths"]
        require(len(widths) == 9 and widths[0] == 0 and min(widths) >= 0, key)
        if key[-2] in ("B", "S"):
            if key[-2] == "S":
                require(widths[1] == ok, key)
            require(sum(i * n for i, n in enumerate(widths)) == ok, key)
            commits = sum(widths)
        else:
            require(sum(widths) == 0 and a["QueueUS"] == [0, 0], key)
            commits = ok
        require(a["Conflicts"] >= 0 and a["Other"] == 0 and
                a["Attempts"] == commits + a["Conflicts"], key)
        name = key + "0"
        require(set(a["Names"]) == {name}, key)
        s = a["Names"][name]
        require(s["Delivered"] == s["Acked"] == ok and s["Failures"] == 0, name)
        require(0 <= s["AckInWindow"] <= ok - s["Behind"] <= ok, name)
        require(s["Pulls"] - s["Empty"] == s["Acks"], name)
        lanes = 64 if key[-3] == "U" else 1
        evidence.extend([f"REPLAY {key} {ok}", f"AUDIT {name} {ok} {2 * ok} {lanes}"])
    require(evidence == [line for line in lines if line.startswith(("REPLAY ", "AUDIT "))],
            "audit or replay coverage")
    return arms


def reduction(direct, grouped):
    before = direct["ScheduledUS"][0]
    return 100 * (before - grouped["ScheduledUS"][0]) / before


def passes(direct, grouped):
    # All pairs have the same slot count. Count errors and misses separately.
    return (reduction(direct, grouped) >= 15 and grouped["Errors"] <= direct["Errors"]
            and grouped["OK"] + grouped["Errors"] >= direct["OK"] + direct["Errors"])


def ms(pair):
    return "/".join(f"{us / 1000:.2f}" for us in pair)


def comparisons(arms, widths_only):
    modes = "DSB" if widths_only else "DB"
    for i in range(0, len(arms), len(modes)):
        by_mode = {a["ID"][-2]: a for a in arms[i:i + len(modes)]}
        for j, baseline in enumerate(modes):
            for candidate in modes[j + 1:]:
                yield by_mode[baseline], by_mode[candidate]


def report(arms, widths_only=False):
    print("| Arm | OK | Late/busy | Scheduled ms | Queue ms | Width | Attempts | 1020 | ACK lag ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for a in arms:
        s = a["Names"][a["ID"] + "0"]
        width = a["OK"] / (sum(a["Widths"]) or a["OK"])
        wait = ms(a["QueueUS"]) if sum(a["Widths"]) else "–"
        print(f'| {a["ID"]} | {a["OK"]} | {a["SkippedLate"]}/{a["SkippedBusy"]} | '
              f'{ms(a["ScheduledUS"])} | {wait} | {width:.2f} | {a["Attempts"]} | '
              f'{a["Conflicts"]} | {ms(s["LagUS"])} |')
    print()
    for d, b in comparisons(arms, widths_only):
        print(d["ID"], b["ID"], f'{reduction(d, b):+.2f}%', passes(d, b))


if __name__ == "__main__":
    widths_only = "--width" in sys.argv[2:]
    report(parse(Path(sys.argv[1]).read_text().splitlines(), widths_only), widths_only)
