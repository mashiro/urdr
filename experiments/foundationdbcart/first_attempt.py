"""Order, validation and accounting for the private first-attempt overlay."""


def plan():
    tokens = "F0 F1 R3 R2 R0 R1 F3 F2 F2 F3 R1 R0 R2 R3 F1 F0".split()
    return [(token, (i//2+j) % 2 == 0)
            for i in range(0, 16, 2) for j in range(2)
            for token in tokens[i:i+2]]


def parts(ticks, elapsed):
    spans = [b-a for a, b in zip(ticks, ticks[1:])]
    assert min(spans) >= 0 and sum(spans) == elapsed
    return spans


def slow(rows):
    ranked = sorted(rows, key=lambda r: (-r[0], r[1]))
    k = (len(rows)+99)//100
    return ranked[:k], ranked[k:]


NAMES = ("dispatch item execute lookupOut lookupGW lookupIn toHistory historyOut "
         "historyGW historyIn decide commitOut enter prepare submit ready resume "
         "check gaps later gwReturn commitIn result").split()


def decode(trace, row):
    count = row["retries"]+1
    expected = "execute L0 L1 L2 L3 H0 H1 H2 H3 C0 C1".split()
    expected += ["tx", "future"]*count + ["C2", "C3", "write"]
    assert [m["Tag"] for m in trace] == expected
    due, sent, done = trace[-1]["T"]
    ticks = [due, sent]
    pending = []
    for m in trace[:-1]:
        if m["Tag"] == "future":
            a, b, c, d, e, flag = m["T"]
            assert flag in (0, 1) and (flag or c == d)
            pending.append(flag)
            ticks.extend([a, b, c, d, e])
        else:
            [t] = m["T"]
            ticks.append(t)
    spans = parts(ticks+[done], row["elapsed"])
    gaps = sum(spans[18:-3:6])
    result = spans[:18]+[gaps, sum(spans[18:-3])-gaps]+spans[-3:]
    assert len(result) == len(NAMES) and sum(result) == row["elapsed"]
    return result, pending
