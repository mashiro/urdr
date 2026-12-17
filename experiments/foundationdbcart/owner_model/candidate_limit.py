"""Logical work for distinct second versions. Each True marks a foreign predecessor."""

from dataclasses import dataclass, field


def layouts():
    return {
        "none": [False]*32,
        "last": [False]*31 + [True],
        "dense": [False] + [True]*31,
        "alternating": [False, False] + [True, False]*15,
        "abrupt": [False] + [True]*15 + [False]*16,
        "sparse": [False]*8 + [True] + [False]*23,
    }


@dataclass
class Cost:
    pulls: int = 0
    copies: int = 0
    previous: int = 0
    ends: list = field(default_factory=list)

    @property
    def probes(self):
        return 128 * self.pulls

    @property
    def acks(self):
        return len(self.ends)

    def payload(self, current, prior):
        """Uniform event data bytes on successful drains without reissues."""
        issued = self.copies * current
        acked = self.ends[-1] * current
        return issued, issued, self.previous * prior, acked, acked


class Lane:
    """One subscriber lane. Model intervals only, assuming valid lease transitions."""

    def __init__(self, rows):
        self.rows = rows
        self.bad = None
        self.missing_previous = None
        self.active = None
        self.after = 0
        self.cut = {}
        self.cost = Cost()

    def verify(self, start, end):
        if self.bad in range(start, end):
            raise ValueError("candidate mismatch")

    def issue(self, adaptive, gateway="A"):
        if self.active is not None:
            self.verify(*self.active)
            return self.active

        width = 4 if adaptive and self.cut.get(gateway) else 32
        limit = min(len(self.rows), self.after + width)
        self.verify(self.after, limit)
        self.cost.pulls += 1
        self.cost.copies += limit - self.after
        end = limit
        for i in range(self.after + 1, limit):
            self.cost.previous += 1
            if i == self.missing_previous:
                raise ValueError("missing predecessor")
            if self.rows[i]:
                end = i
                break
        self.active = self.after, end
        if adaptive:
            self.cut[gateway] = end < limit
        return self.active

    def ack(self, ticket):
        if ticket != self.active:
            raise ValueError("wrong interval")
        self.verify(*ticket)
        self.after = ticket[1]
        self.cost.ends.append(self.after)
        self.active = None


def drain(rows, adaptive, mode="warm"):
    lane = Lane(rows)
    while lane.after < len(rows):
        if mode == "restart":
            lane.cut.clear()
        gateway = "B" if mode == "switch" and lane.cost.pulls % 2 else "A"
        lane.ack(lane.issue(adaptive, gateway))
    return lane.cost


if __name__ == "__main__":
    for name, rows in layouts().items():
        for mode in ("fixed", "warm", "restart", "switch"):
            c = drain(rows, mode != "fixed", mode)
            print(name, mode, c.pulls, c.acks, c.probes, c.copies, c.previous,
                  c.payload(1, 1), c.payload(4096, 4096))
