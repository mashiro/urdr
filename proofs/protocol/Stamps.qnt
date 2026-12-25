// FoundationDB transactions commit decisions in groups, and a reader
// resumes between events of one transaction.
module Stamps {
  // The checker replaces these lines to inject a fault or to give both
  // groups the same single decision.
  pure val fault = "normal"
  pure val single = false

  // Offset orders the events of one stamp.
  type Row = { stamp: int, offset: int, decision: int }
  type State = {
    // The number of events that each decision writes.
    widths: int -> int,
    pc: int -> str,
    view: int -> Set[int],
    done: Set[int],
    log: List[Row],
    stamp: int,
    cursor: int,
    seen: List[Row]
  }
  var s: State

  pure val groups = Set(1, 2)
  pure val decisions = 1.to(3)
  pure def members(g) = if (single) Set(2) else Set(g, g + 1)

  action init = {
    nondet widths = decisions.setOfMaps(0.to(2)).oneOf()
    s' = {
      widths: widths,
      pc: groups.mapBy(_ => "start"),
      view: groups.mapBy(_ => Set()),
      done: Set(),
      log: [],
      stamp: 0,
      cursor: 0,
      seen: []
    }
  }

  action read(g) = all {
    s.pc.get(g) == "start",
    s' = { ...s,
      view: s.view.set(g, s.done.intersect(members(g))),
      pc: s.pc.set(g, "stage") }
  }

  action conflict(g) = all {
    s.pc.get(g) == "stage",
    s.view.get(g) != s.done.intersect(members(g)),
    s' = { ...s, pc: s.pc.set(g, "start") }
  }

  action commit(g) = {
    def count(k) = if (k.in(s.view.get(g))) 0 else s.widths.get(k)
    val first = if (single) 2 else g
    val a = count(first)
    val b = if (single) 0 else count(g + 1)
    val rows = range(0, a + b).foldl([], (rows, i) => rows.append({
      stamp: s.stamp + 1,
      offset: if (fault == "reset" and i >= a) i - a else i,
      decision: if (i < a) first else g + 1
    }))
    all {
      s.pc.get(g) == "stage",
      s.view.get(g) == s.done.intersect(members(g)) or fault == "blind",
      s' = { ...s,
        pc: s.pc.set(g, "finished"),
        done: s.done.union(members(g)),
        stamp: s.stamp + 1,
        log: s.log.concat(rows) }
    }
  }

  action consume = {
    val skipped = fault == "stampOnly" and s.cursor > 0 and
      s.log[s.cursor].stamp == s.log[s.cursor - 1].stamp
    all {
      s.cursor < s.log.length(),
      s' = { ...s,
        seen: if (skipped) s.seen else s.seen.append(s.log[s.cursor]),
        cursor: s.cursor + 1 }
    }
  }

  action step = {
    nondet g = groups.oneOf()
    any {
      read(g),
      conflict(g),
      commit(g),
      consume,
      s' = s
    }
  }

  val atomic = decisions.forall(k =>
    s.log.indices().filter(i => s.log[i].decision == k).size() ==
      (if (k.in(s.done)) s.widths.get(k) else 0))
  val ordered = 1.to(s.log.length() - 1).forall(i => {
    val before = s.log[i - 1]
    val row = s.log[i]
    row.stamp > before.stamp or
      (row.stamp == before.stamp and row.offset == before.offset + 1)
  })
  val resume = s.seen == s.log.slice(0, s.cursor)
  val safety = atomic and ordered and resume
}
