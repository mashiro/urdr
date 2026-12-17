"""Disjoint serial Pull packing diagnostics on saved full probes only."""
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
from pathlib import Path

from demand import lane
import event_timing as event
from lane_probe import join
import subscriber
import wake


@dataclass(frozen=True)
class Call:
    shard: int
    hints: tuple
    issue: int = 1
    selected: int = 1
    commit: int = 0
    ack: int = 2
    count: int = 1
    phase: str = ""
    cold: int = 0
    times: tuple = ()


def pack(rows, width, *, strict=True, cap=None, margin=0, budget=9_750_000_000):
    """Return absorbed indices. Only the offline scorer sees later calls."""
    if cap is None:
        cap = 16 if strict else 32*width
    n = len(rows)
    best = [0]*(n+1)
    step = [1]*n
    for i in reversed(range(n)):
        anchor = rows[i]
        best[i] = best[i+1]
        if anchor is None:
            continue
        size = anchor.count
        for d, shard in enumerate(anchor.hints[:width-1], 1):
            j = i+d
            if j >= n or rows[j] is None or rows[j].shard != shard:
                break
            other = rows[j]
            size += other.count
            if size > cap or (strict and (other.commit+margin >= anchor.issue
                                         or other.ack-anchor.selected >= budget)):
                break
            gain = d+best[j+1]
            if gain >= best[i]:
                best[i], step[i] = gain, d+1
    absorbed = []
    i = 0
    while i < n:
        absorbed.extend(range(i+1, i+step[i]))
        i += step[i]
    assert len(absorbed) == best[0]
    return absorbed


def sequence(ok, polls, index, name):
    batches = defaultdict(list)
    by_pos = {}
    for r in ok.values():
        batch = r["batch"+name]
        batches[batch].append(r)
        by_pos[r["pos"]] = batch
    for _, sub, pos, _, returned, *_ in polls:
        if sub != event.ARM+name:
            continue
        if not pos:
            yield None
            continue
        batch = by_pos[pos]
        group = batches.pop(batch)
        probe = index[sub, pos]
        wake.check_probe(probe, False)
        issued, selected = probe["Issued"], probe["Selected"]
        assert batch[0] <= issued <= selected <= batch[1] <= returned
        assert 1 <= len(group) <= 32
        slots = [r["slot"] for r in group]
        first, = [r["slot"] for r in group if r["pos"] == pos]
        yield Call(lane(pos), tuple(probe["Other"] or ()), issued, selected,
                   max(r["commit"] for r in group), batch[-1], len(group),
                   ("H1", "U", "H2")[first//1024],
                   sum(s >= 2048 and lane(pos) != 47 for s in slots), batch)
    assert not batches


def prior(rows, indices, waits):
    """Union of complete earlier nonempty Pulls inside selected waits."""
    saved = set(indices)
    reached = set()
    c = Counter(tail=len(waits))
    for i, row in enumerate(rows):
        if row is None:
            continue
        a, b, h, d, e, f = row.times
        c["sqlNS"] += d-h
        c["ackNS"] += f-e
        c["pullNS"] += b-a
        matches = {k for k, (start, end) in enumerate(waits) if start <= a and b <= end}
        if matches:
            c["priorNS"] += b-a
            if i in saved:
                reached.update(matches)
                c["savedNS"] += b-a
    c["reached"] = len(reached)
    return c


def score(rows, width, stats, bursts, waits):
    grants = [r for r in rows if r]
    indices = pack(rows, width)
    saved = [rows[i] for i in indices]
    c = Counter(pulls=stats["Pulls"], empty=stats["Empty"], grants=len(grants),
                observed_empty=rows.count(None), candidates=sum(bool(r.hints) for r in grants),
                full=sum(len(r.hints) >= width-1 for r in grants),
                extras=sum(min(width-1, len(r.hints)) for r in grants),
                ordered=len(pack(rows, width, strict=False)),
                count=len(pack(rows, width, strict=False, cap=32)),
                bytes=len(pack(rows, width, strict=False, cap=16)),
                timed=len(pack(rows, width, cap=32)),
                strict=len(saved), margin=len(pack(rows, width, margin=2_000_000)),
                short=len(pack(rows, width, budget=100_000_000)))
    assert c["pulls"] == c["empty"]+len(grants)
    for phase in ("H1", "U", "H2"):
        part = [r for r in grants if r.phase == phase]
        c[phase] = len(part)
        c[phase+"Hint"] = sum(bool(r.hints) for r in part)
        c[phase+"Saved"] = sum(r.phase == phase for r in saved)
    if bursts:
        c["cold"] = sum(r.cold for r in grants)
        c["coldSaved"] = sum(r.cold for r in saved)
    c.update(prior(rows, indices, waits))
    return c


def campaign(label, order, layout):
    lines = Path("raw/profile-"+label+".log").read_text().splitlines()
    edges = [i for i, s in enumerate(lines) if s.startswith("GROUP ")]
    assert lines[-1] == "COMPLETE"
    assert ["".join(lines[i].split()[1:]) for i in edges] == order
    total = defaultdict(Counter)
    floors = defaultdict(list)
    for i, (cell, start, end) in enumerate(zip(order, edges, edges[1:]+[len(lines)]), 1):
        if cell[1] != "1":
            continue
        trial = lines[start:end]

        def read(tag):
            return [json.loads(s[len(tag)+1:]) for s in trial if s.startswith(tag+" ")]

        arm = read("ARM")[-1]
        events, = read("EVENTS")
        polls, = read("POLLS")
        probes, = read("SPARES")
        rejected = []
        ok = event.validate(events, arm, rejected)
        index = join(probes, [(sub, pos) for _, sub, pos, *_ in polls if pos])
        print(label, i, cell, "early", len(rejected), "unknown", sum(p["Unknown"] for p in probes))
        for name in "01":
            stats = arm["Names"][event.ARM+name]
            timers = []
            subscriber.timelines(ok, polls, name, 1, stats, layout, timers)
            rows = list(sequence(ok, polls, index, name))
            slow, _ = event.split_tail([(r["lag"+name], k) for k, r in ok.items()
                                        if 1024 <= r["slot"] < 2048])
            waits = [(ok[k]["commit"], ok[k]["batch"+name][0]) for _, k in slow]
            for width in (1, 2, 4):
                c = score(rows, width, stats, layout is not None, waits)
                print(label, i, name, width, "earlyTimers", len(timers), dict(c))
                total[width].update(c)
                floors[width].append((c["strict"]/c["pulls"], c["USaved"]/c["U"]))
    for width, c in total.items():
        print("TOTAL", label, width, dict(c))
        print("MIN", label, width, *map(min, zip(*floors[width])))


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    campaign("lanes", event.order(), None)
    campaign("wake", wake.order(), wake.shard)
