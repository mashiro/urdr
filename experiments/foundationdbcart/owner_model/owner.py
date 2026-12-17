"""Deterministic schedules. Each method is one indivisible local step."""

from dataclasses import dataclass


class Fenced(Exception):
    pass


class Conflict(Exception):
    pass


class Mismatch(Exception):
    pass


class Stale(Exception):
    pass


@dataclass(frozen=True)
class Request:
    key: str
    name: str = "add"
    payload: bytes = b""
    expected: int = 0
    events: tuple = ()
    rejection: str | None = None


@dataclass(frozen=True)
class Cut:
    source: str
    target: str
    generation: int
    history: tuple
    outcomes: tuple


class Cell:
    def __init__(self, name, active=False):
        self.name = name
        self.generation = 1 if active else 0
        self.state = "active" if active else "staging"
        self.history = []
        self.log = []
        self.outcomes = {}
        self.sealed = None
        self.incoming = None
        self.parts = set()

    def begin(self, generation, request, *, snapshot=False):
        if self.state != "active" or generation != self.generation:
            raise Fenced
        saved = self.outcomes.get(request.key)
        if saved is not None:
            if saved[:2] != (request.name, request.payload):
                raise Mismatch
        elif len(self.history) != request.expected:
            raise Stale
        return Attempt(self, request, None if snapshot else (self.state, generation),
                       len(self.log), saved)

    def freeze(self, generation, target):
        if self.state == "active" and generation == self.generation and target != self.name:
            self.state = "frozen"
            self.generation += 1
            self.sealed = Cut(self.name, target, self.generation,
                              tuple(self.history), tuple(self.outcomes.items()))
        if (self.sealed is None or self.sealed.target != target
                or self.sealed.generation != generation + 1):
            raise Fenced
        return self.sealed

    def copy(self, cut, part):
        if (self.state != "staging" or cut.target != self.name
                or self.incoming not in (None, cut)):
            raise Fenced
        if part == "history":
            self.history = list(cut.history)
        elif part == "outcomes":
            self.outcomes = dict(cut.outcomes)
        else:
            raise ValueError(part)
        self.incoming = cut
        self.parts.add(part)

    def activate(self, cut):
        if cut is None or self.incoming != cut or self.state == "frozen":
            raise Fenced
        if self.state == "active":
            return
        if (self.parts != {"history", "outcomes"}
                or self.history != list(cut.history)
                or self.outcomes != dict(cut.outcomes)):
            raise Fenced
        self.generation = cut.generation
        self.state = "active"


@dataclass(frozen=True)
class Attempt:
    cell: Cell
    request: Request
    guard: tuple | None
    counter: int
    saved: tuple | None

    def commit(self):
        cell, r = self.cell, self.request
        if self.saved is not None:
            return self.saved[2]  # read-only, serialized at begin
        # Only writes validate read conflicts. Each tracked value changes
        # monotonically, so equality suffices for these schedules.
        if self.guard is not None and self.guard != (cell.state, cell.generation):
            raise Conflict
        if (r.key in cell.outcomes or len(cell.history) != r.expected
                or (r.events and len(cell.log) != self.counter)):
            raise Conflict
        token = None
        for event in r.events:
            token = (cell.name, 0, len(cell.log) + 1)
            record = (len(cell.history) + 1, token, event)
            cell.history.append(record)
            cell.log.append(record)
        answer = (len(cell.history), token, r.rejection)
        cell.outcomes[r.key] = (r.name, r.payload, answer)
        return answer


def consume(receipts, event):
    """One application transaction for one stream starting at version zero."""
    version, position, value = event
    if position in receipts:
        return
    if version != len(receipts) + 1:
        raise Stale
    receipts[position] = value
