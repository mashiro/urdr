"""Offline read classification and decision rules for the private overlay."""

import json
import re
import sys
from pathlib import Path

import app_budget as b
import app_windows


def edit(src, changes):
    for old, new in changes:
        if src.count(old) != 1:
            raise ValueError("Unexpected trial source: " + old)
        src = src.replace(old, new)
    return src


def overlay(out):
    app_windows.instrument(out)
    main = out / "main.go"
    main.write_text(edit(main.read_text(), [
        ("monitored(handler)", "monitored(label(handler))"),
        ("monitored(app.Handler(h))", "monitored(label(app.Handler(h)))"),
        ("Transport: transport", "Transport: labelledTransport{transport}"),
        ('map[string]map[string]stats{"commit": old.commit.summary(), "ack": old.ack.summary()}',
         'readSummary(old)'),
    ]))
    service = Path("_trial/service.go").read_text()
    (out / "service.go").write_text(edit(service, [
        ("return historyPage(tx, id,", "return historyPage(observePage(ctx), tx, id,"),
        ("func historyPage(tx ", "func historyPage(p *pageRead, tx "),
        ("n := version(current.MustGet())", "n := p.current(tx, id, after, through, current)"),
        ("if n == after {", "if n == after {\n\t\tp.done()"),
        ("rows := tx.GetRange(fdb.KeyRange{Begin: history(id, after+1), End: history(id, n+1)}, "
         "fdb.RangeOptions{Limit: 256}).GetSliceOrPanic()", "rows := p.rangeRows(tx, id, after, n)"),
        ("out, err := recorded(prior.MustGet(), id, hash)",
         "p := observePage(ctx)\n\t\tout, err := recorded(p.prior(prior), id, hash)"),
        ("page, err := historyPage(tx, id,", "page, err := historyPage(p, tx, id,"),
    ]))
    target = out / "overlay.json"
    data = json.loads(target.read_text())
    root = "/repo/experiments/foundationdbcart"
    data["Replace"][root + "/_trial/service.go"] = "/out/service.go"
    data["Replace"][root + "/_trial/reads.go"] = root + "/_probe/reads.go"
    data["Replace"][root + "/_trial/zreads_test.go"] = root + "/_probe/reads_test.go"
    target.write_text(json.dumps(data))


def safe(memory, free):
    available = int(re.search(r"MemAvailable:\s+(\d+)", memory)[1])
    full = float(re.search(r"full avg10=([\d.]+)", memory)[1])
    return available >= 512 * 1024 and full < 10 and free >= 12


def qualifies(stages):
    return len(stages) == 2 and all(
        x["eligible"] > 0 and x["needed"] >= 0.95 * x["eligible"]
        and x["wait_ms"] >= 0.03 * x["budget_ms"] for x in stages
    )


def classify(op, counters, count, policy):
    totals = {k: v["N"] for k, v in counters.items()}
    b.require(totals["head"] == totals["elapsed"] == count)
    b.require(totals["equal"] + totals["fetch"] == count)
    b.require(totals["rows"] == totals["fetch"])
    b.require(totals["outcome"] == (count if op in b.APP[:2] else 0))
    b.require(totals["early"] == (totals["eligible"] if policy == "B" else 0))
    if op == "GetCart":
        b.require(totals["needed"] == totals["fetch"])
    else:
        b.require(totals["eligible"] == totals["needed"] == 0)
    return dict(count=count, equal=totals["equal"], ranges=totals["fetch"],
                eligible=totals["eligible"], needed=totals["needed"], early=totals["early"],
                rows=round(totals["rows"] * counters["rows"]["Mean"]),
                wait_ms=totals["fetch"] * counters["fetch"]["Mean"] / 1000,
                mean_ms={k: counters[k]["Mean"] / 1000 for k in
                         ("outcome", "head", "fetch", "elapsed")})


def parse(text):
    policy = app_windows.line(text, "policy")
    b.require(policy in ("A", "B") and "\non\non\n" in text)
    stages = app_windows.parse(text, "read-pages")
    windows = [json.loads(line) for line in re.findall(r"^window (.+)$", text, re.M)]
    for item, window in zip(stages, windows[1:], strict=True):
        b.require(window["other"]["head"]["N"] == 0)
        item["policy"] = policy
        item["pages"] = {
            op: classify(op, window[op], item["handlers"][op]["count"], policy)
            for op in b.APP
        }
        item["pages"]["GetCart"]["budget_ms"] = item["vus"] * 30000
    return stages


def read_growth(low, high):
    def costs(item):
        create, add, cart, totals = (item["pages"][key] for key in b.APP)
        weight = create["count"] / item["adds"]
        times = {
            "query_heads": cart["mean_ms"]["head"] + totals["mean_ms"]["head"],
            "outcomes": add["mean_ms"]["outcome"] + weight * create["mean_ms"]["outcome"],
            "lookup_heads": add["mean_ms"]["head"] + weight * create["mean_ms"]["head"],
            "cart_fetch": cart["wait_ms"] / item["adds"],
            "add_fetch": add["wait_ms"] / item["adds"],
        }
        gateway = item["parts"]["lookup"] + item["parts"]["history"]
        times["other"] = gateway - sum(times.values())
        return times

    first, last = costs(low), costs(high)
    delta = {k: last[k] - v for k, v in first.items()}
    total = sum(delta.values())
    return dict(read_delta_ms=total, delta_ms=delta,
                share_pct={k: 100 * v / total for k, v in delta.items()} if total else None)


def compare(base, trial):
    b.require(base["policy"] == "A" and trial["policy"] == "B")
    b.require(base["vus"] == trial["vus"])
    rate = trial["adds_per_second"] / base["adds_per_second"]
    phase = (trial["pages"]["GetCart"]["mean_ms"]["elapsed"] /
             base["pages"]["GetCart"]["mean_ms"]["elapsed"])
    tails = {op: [z / a for a, z in zip(base["tails_ms"][op], trial["tails_ms"][op],
                                        strict=True)] for op in ("AddItem", "GetCart")}
    passed = rate >= 1.03 and phase <= 0.90 and all(max(t) <= 1 for t in tails.values())
    return dict(vus=base["vus"], rate_ratio=rate, phase_ratio=phase, tails_ratio=tails,
                passes=passed)


if __name__ == "__main__":
    runs = []
    for arg in sys.argv[1:]:
        rows = parse(Path(arg).read_text())
        runs.append(rows)
        for row in rows:
            print(json.dumps(row, allow_nan=False))
        print(json.dumps(read_growth(*rows)))
        if rows[0]["policy"] == "A":
            print(json.dumps({"qualifies": qualifies([x["pages"]["GetCart"] for x in rows])}))
    if len(runs) == 4:
        for i, j in ((0, 1), (3, 2)):
            for base, trial in zip(runs[i], runs[j], strict=True):
                print(json.dumps(compare(base, trial)))
