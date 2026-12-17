"""Validate and tabulate an eight-second dense campaign."""
import json
import sys
from pathlib import Path


def require(condition, context):
    if not condition:
        raise ValueError(context)


def parse(lines):
    require(lines and lines[-1] == "PASS", "unfinished run")
    order = ["U1", "H1", "H2", "U2"]
    expected = [(f"p{rate:03}{i}{label}", rate) for rate in (32, 512)
                for i, label in enumerate(order + order[::-1])]
    arms = [json.loads(line[4:]) for line in lines if line.startswith("ARM ")]
    require([(a["ID"], a["Rate"]) for a in arms] == expected, "order")
    usage = {}
    for line in lines:
        if line.startswith("RESOURCE "):
            _, key, stage, field, raw = line.split(" ", 4)
            if field == "cpu.stat":
                usage[key, stage] = dict(row.split() for row in json.loads(raw).splitlines())
    audits = []
    for a in arms:
        key, ok = a["ID"], a["OK"]
        require(ok + a["Errors"] + a["SkippedLate"] + a["SkippedBusy"]
                == a["Slots"] == a["Rate"] * 8, key)
        require(0 < ok and 0 <= a["InWindow"] <= ok, key)
        require(a["Attempts"] == ok + a["Conflicts"] + a["Other"], key)
        require(set(a["Names"]) == {key + str(i) for i in range(int(key[-1]))}, key)
        for name, s in sorted(a["Names"].items()):
            require(s["Delivered"] == s["Acked"] == ok and s["Failures"] == 0, name)
            require(0 <= s["AckInWindow"] <= ok - s["Behind"] <= ok, name)
            require(s["Pulls"] - s["Empty"] == s["Acks"]
                    and s["Gets"] % 128 == 0 and s["Gets"] >= s["Pulls"] * 128
                    and 0 < s["Checked"] <= s["Gets"] // 2, name)
            lanes = 64 if key[-2] == "U" else 1
            audits.append(f"AUDIT {name} {ok} {2 * ok} {lanes}")
        require(all((key, stage) in usage for stage in ("before", "after")), key)
        for field in ("usage_usec", "throttled_usec"):
            a[field] = (int(usage[key, "after"][field])
                        - int(usage[key, "before"][field]))
    require(sorted(audits) == sorted(line for line in lines if line.startswith("AUDIT ")),
            "audit coverage")
    return arms


def report(arms):
    print("ID OK window late busy errors scheduled_ms_p95/p99 attempts conflicts "
          "gets/event unused_pct ack_lag_ms_p95 behind drain_ms cpu_s throttle_ms")
    for a in arms:
        names = list(a["Names"].values())
        gets = sum(s["Gets"] for s in names)
        unused = 100 * (1 - 2 * sum(s["Checked"] for s in names) / gets)
        latency = "/".join(f"{x/1000:.2f}" for x in a["ScheduledUS"])
        lag = "/".join(f'{s["LagUS"][0]/1000:.1f}' for s in names)
        behind = "/".join(str(s["Behind"]) for s in names)
        print(a["ID"], a["OK"], a["InWindow"], a["SkippedLate"], a["SkippedBusy"],
              a["Errors"], latency, a["Attempts"], a["Conflicts"],
              round(gets / (len(names) * a["OK"]), 1), round(unused, 1), lag, behind,
              a["DrainMS"], round(a["usage_usec"] / 1e6, 2), a["throttled_usec"] // 1000)


if __name__ == "__main__":
    report(parse(Path(sys.argv[1]).read_text().splitlines()))
