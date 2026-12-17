"""Validate the doubled settled schedule and account for each event in ns."""
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median
import sys

import history
import settled
import variance

ARM = "a12801YF2"


def order():
    count = Counter()
    result = []
    for group in "FRRFRFFR":
        result.extend(group+n for n in ("01" if count[group] % 2 == 0 else "10"))
        count[group] += 1
    return result


def split_tail(values):
    ranked = sorted(values, reverse=True)
    n = (len(values)+99)//100
    return ranked[:n], ranked[n:]


def decode(rows, rejected_starts=None):
    fields = defaultdict(list)
    for kind, *data in rows:
        fields[kind].append(data)
    [[slot]] = fields.pop("slot")
    if "write" not in fields:
        assert len(fields) == 1 and set(fields) <= {"late", "busy"}
        kind, [[due]] = fields.popitem()
        return dict(slot=slot, due=due, miss=kind)
    [[due, sent, done, pos, elapsed]] = fields.pop("write")
    tx = fields.pop("tx")
    assert pos and tx[-1][-1] == pos
    assert [r[3] for r in tx] == [1020]*(len(tx)-1)+[0]
    clock = [due, sent, *(x for r in tx for x in r[:3]), done]
    if sent < due and rejected_starts is not None:
        rejected_starts.append((slot, sent-due))
        clock = clock[1:]
    assert sorted(clock) == clock
    start, submit, commit = tx[-1][:3]
    failed = sum(r[2]-r[0] for r in tx[:-1])
    gaps = sum(b[0]-a[2] for a, b in zip(tx, tx[1:]))
    parts = [sent-due, tx[0][0]-sent, failed, gaps, submit-start,
             commit-submit, done-commit]
    assert sum(parts) == done-due
    result = dict(slot=slot, pos=pos, due=due, write=parts, elapsed=elapsed,
                  skew=done-due-elapsed, retries=len(tx)-1)
    assert set(fields) == {"pull", "sql", "ack"}
    for items in fields.values():
        assert sorted(r[:2] for r in items) == [[ARM+n, pos] for n in "01"]
    for n in "01":
        def get(kind):
            return next(r[2:] for r in fields[kind] if r[0] == ARM+n)

        stamp, begin, pulled = get("pull")
        handler, applied = get("sql")
        ack, end = get("ack")
        assert begin <= pulled <= handler <= applied <= ack <= end
        recorded = stamp*1000
        assert start-999 <= recorded <= submit
        assert result.setdefault("recorded", recorded) == recorded
        result["batch"+n] = (begin, pulled, handler, applied, ack, end)
        result["commit"] = commit
        result[n] = [commit-recorded, begin-commit, pulled-begin, handler-pulled,
                     applied-handler, ack-applied, end-ack]
        assert sum(result[n]) == end-recorded
        result["lag"+n] = end//1000-stamp
    return result


def tails(values):
    values = sorted(values)
    return [values[(len(values)*p+99)//100-1] for p in (95, 99)]


def validate(raw, arm, rejected_starts=None):
    decoded = {key: decode(rows, rejected_starts) for key, rows in raw.items()}
    assert sorted(r["slot"] for r in decoded.values()) == list(range(3072))
    assert len({r["due"]-7812500*r["slot"] for r in decoded.values()}) == 1
    missed = Counter(r["miss"] for r in decoded.values() if "miss" in r)
    assert (missed["late"], missed["busy"]) == (arm["SkippedLate"], arm["SkippedBusy"])
    ok = {k: r for k, r in decoded.items() if "miss" not in r}
    assert len(ok) == len({r["pos"] for r in ok.values()}) == arm["OK"]
    assert sum(r["retries"] for r in ok.values()) == arm["Conflicts"]
    assert tails(r["elapsed"]//1000 for r in ok.values()) == arm["ScheduledUS"]
    for n in "01":
        assert tails(r["lag"+n] for r in ok.values()) == arm["Names"][ARM+n]["LagUS"]
    print("MATCH", len(ok), missed, "skewNS", max(abs(r["skew"]) for r in ok.values()))
    return ok


def occupied(left, right, batches):
    """Intersect previous nonempty calls on the same reactor with positive wait."""
    pull = sql = ack = other = 0
    i = bisect_left(batches, (right,))
    while i > 0 and batches[i-1][-1] > left:
        i -= 1
        a, b, c, d, e, f = [max(left, x) for x in batches[i]]
        assert f <= right
        pull += b-a
        sql += d-c
        ack += f-e
        other += c-b+e-d
    return [pull, sql, ack, other, max(0, right-left)-pull-sql-ack-other]


def turns(commit, begin, batches):
    # Successful grants starting strictly between commit observation and this Pull.
    return max(0, bisect_left(batches, (begin,))-bisect_left(batches, (commit+1,)))


def previous(ok):
    for n in "01":
        batches = sorted({r["batch"+n] for r in ok.values()})
        assert all(a[-1] <= b[0] for a, b in zip(batches, batches[1:]))
        for r in ok.values():
            r["turns"+n] = turns(r["commit"], r["batch"+n][0], batches)
            r["prior"+n] = occupied(r["commit"], r["batch"+n][0], batches)


def describe(trial, label, kind, group, rows):
    parts = [r[kind] for r in rows]
    sums = list(map(sum, zip(*parts)))
    total = sum(sums)
    print("PART", trial, label, kind, group, len(rows),
          sum(r["retries"] > 0 for r in rows),
          sum(p[1] < 0 for p in parts),
          round(median(map(sum, parts))/1e6, 3),
          "medianUS", *(round(median(c)/1000, 1) for c in zip(*parts)),
          "share%", *(round(x*100/total, 2) for x in sums))
    if kind != "write":
        prior = list(map(sum, zip(*(r["prior"+kind] for r in rows))))
        counts = [r["turns"+kind] for r in rows]
        print("TURNS", trial, label, kind, group, median(counts), max(counts))
        print("PRIOR", trial, label, kind, group,
              *(round(100*x/total, 2) for x in prior),
              "inclusiveSQL%", round(100*(prior[1]+sums[4])/total, 2))
    if group == "tail":
        if kind == "write":
            print("RETRY", trial, label, sum(r["retries"] > 0 for r in rows),
                  len(rows), round(100*sum(sums[2:4])/total, 2))
        else:
            # Split at observed commit, preserving late client returns.
            print("DELIVERY", trial, label, kind,
                  round(100*sums[4]/total, 2),
                  round(100*sum(sums[1:3])/total, 2),
                  sum(p[1]+p[2] < 0 for p in parts))


def analyze(trial, ok):
    previous(ok)
    for label in "HU":
        group = {k: r for k, r in ok.items() if "HUH"[r["slot"]//1024] == label}
        for kind in ("write", "0", "1"):
            def rank(r):
                return r["elapsed"] if kind == "write" else r["lag"+kind]*1000

            slow, rest = split_tail([(rank(r), k) for k, r in group.items()])
            for tag, subset in (("tail", slow), ("rest", rest)):
                rows = [group[k] for _, k in subset]
                describe(trial, label, kind, tag, rows)
                clean = [r for r in rows if not r["retries"]]
                if clean and kind == "write":
                    describe(trial, label, kind, tag+"Clean", clean)
            for _, key in slow:
                row = group[key]
                if kind != "write":
                    print("WAIT", trial, label, kind, key, row["turns"+kind],
                          row["lag0"], row["lag1"], *(round(x/1000, 1) for x in row["prior"+kind]))
                print("TOP", trial, label, kind, key, row["pos"], row["retries"],
                      *(round(x/1000, 1) for x in row[kind]))


def idle(trial, lines):
    samples = [line.split(maxsplit=2) for line in lines if line.startswith("IDLESTATS ")]
    assert [s[1] for s in samples] == ["idle", "ready"]
    before, after = [json.loads(s[2]) for s in samples]
    for section in ("io", "tables"):
        assert before[section].keys() == after[section].keys()
        for name, row in before[section].items():
            delta = [(y or 0)-(x or 0) for x, y in zip(row, after[section][name])]
            assert min(delta) >= 0
            print("PG", trial, section, name, *delta)


def campaign(path):
    lines = path.read_text().splitlines()
    assert lines[1] == "100"
    complete = lines[-1] == "COMPLETE"
    monitor = path.with_suffix(".monitor").read_text().splitlines()
    edges = [i for i, line in enumerate(lines) if line.startswith("GROUP ")]
    observed = ["".join(lines[i].split()[1:]) for i in edges]
    assert observed == order()[:len(edges)]
    if complete:
        assert observed == order()
        print("GUARDS", *variance.pressure(monitor))
    else:
        print("INCOMPLETE", observed, "last monitor", monitor[-5:])
        if lines[edges[-1]:].count("PASS") == 0:
            print("UNFINISHED", observed[-1])
            lines = lines[:edges.pop()]
    if complete:
        settled.coverage(path, lines)
    seed = history.process(lines[:edges[0]] if edges else lines, "seed", 0)
    rejected = []
    cells = defaultdict(list)
    pair = {}
    for i, (cell, start, end) in enumerate(zip(order(), edges, edges[1:]+[len(lines)]), 1):
        trial = lines[start:end]
        print("TRIAL", i, cell)
        settled.verify_status(trial, settled.WARM)
        try:
            settled.timing(trial, settled.WARM)
        except ValueError as error:
            print("REJECT timing", i, error)
            rejected.append(i)
        idle(i, trial)
        metrics, usage = history.process(trial, cell[0], seed)
        cells[cell].append(metrics)
        pair[cell[1]] = [usage, *metrics]
        if i % 2 == 0:
            print("ON/OFF", i//2, cell[0], *(round(x/y, 5) for x, y in zip(pair["1"], pair["0"])))
        traces = [line[7:] for line in trial if line.startswith("EVENTS ")]
        assert len(traces) == int(cell[1])
        if traces:
            arm = [json.loads(line[4:]) for line in trial if line.startswith("ARM ")][-1]
            analyze(i, validate(json.loads(traces[0]), arm))
    for cell, rows in cells.items():
        print("STABLE", cell, variance.stable(rows, 3072),
              [(min(x), max(x)) for x in zip(*rows)])

    if rejected or not complete:
        print("DIAGNOSTIC ONLY, complete", complete, "timing failures", rejected)
        raise SystemExit(1)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    campaign(Path(sys.argv[1]))
