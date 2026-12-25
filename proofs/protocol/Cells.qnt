// Two FoundationDB databases bind their sources. Workers copy events to
// SQL before they acknowledge them.
module Cells {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type Row = { source: int, position: int }
  type State = {
    owner: int -> int,
    accepted: Set[{ cell: int, source: int }],
    log: int -> List[Row],
    receipts: Set[Row],
    ack: int -> int,
    live: Set[int]
  }
  var s: State

  pure val cells = Set(1, 2)

  action init = s' = {
    owner: cells.mapBy(_ => 0),
    accepted: Set(),
    log: cells.mapBy(_ => []),
    receipts: Set(),
    ack: cells.mapBy(_ => 0),
    live: Set()
  }

  action bind(c, source) = all {
    s.owner.get(c).in(Set(0, source)) or fault == "rebind",
    s' = { ...s,
      owner: s.owner.set(c, source),
      accepted: s.accepted.union(Set({ cell: c, source: source })) }
  }

  action appendRow(c) = all {
    s.owner.get(c) == c,
    s.log.get(c).length() < 2,
    s' = { ...s, log: s.log.setBy(c, rows =>
      rows.append({ source: s.owner.get(c), position: rows.length() + 1 })) }
  }

  action pull(c) = all {
    not(c.in(s.live)),
    s.ack.get(c) < s.log.get(c).length(),
    s' = { ...s, live: s.live.union(Set(c)) }
  }

  action persist(c) = all {
    c.in(s.live),
    s' = { ...s, receipts: s.receipts.union(Set(s.log.get(c)[s.ack.get(c)])) }
  }

  action recover(c) = all {
    c.in(s.live),
    s' = { ...s, live: s.live.exclude(Set(c)) }
  }

  action acknowledge(c) = {
    val source = if (fault == "scope") 3 - c else c
    all {
      c.in(s.live),
      { source: source, position: s.ack.get(c) + 1 }.in(s.receipts),
      s' = { ...s,
        ack: s.ack.setBy(c, n => n + 1),
        live: s.live.exclude(Set(c)) }
    }
  }

  action step = {
    nondet c = cells.oneOf()
    nondet source = cells.oneOf()
    any {
      bind(c, source),
      appendRow(c),
      pull(c),
      persist(c),
      recover(c),
      acknowledge(c),
      s' = s
    }
  }

  val pinned = s.accepted.forall(b => s.owner.get(b.cell) == b.source)
  val durable = cells.forall(c =>
    1.to(s.ack.get(c)).forall(i => s.log.get(c)[i - 1].in(s.receipts)))
  val safety = pinned and durable
}
