// More rows of a list are outdated than a page can tell, and commands of another
// release go on making more. A reader goes once through the marks in the order
// of the streams, up to the last one there was at its call, and stores the rows
// that it makes. A stream can have changed again by then: its row is stored all
// the same if it is newer than the stored one, and stays marked. So the reader
// ends however many commands there are.
module ListReads {
  pure val fault = "normal"

  pure val streams = Set(1, 2)
  pure val last = 3

  type Store = { stream: int, version: int, walk: bool }

  // -1 for a deleted stream.
  var now: int -> int
  // The version that the stored row was made from. 0 is no row.
  var rows: int -> int
  var marks: Set[int]
  // What another process has made and not stored yet.
  var late: Set[Store]
  var phase: str
  // The versions at the call, and the first and last marks that are left.
  var called: int -> int
  var cursor: int
  var end: int
  var rounds: int
  // Whether the last page had every command that returned before the call.
  var right: bool

  pure def highest(s: Set[int]): int = s.fold(0, (a, b) => if (a > b) a else b)

  action init = all {
    now' = streams.mapBy(_ => 1), rows' = streams.mapBy(_ => 1), marks' = Set(),
    late' = Set(), phase' = "idle", called' = streams.mapBy(_ => 0),
    cursor' = 0, end' = 0, rounds' = 0, right' = true,
  }

  action commit(s: int, knows: bool): bool = all {
    now.get(s) > 0, now.get(s) < last,
    now' = now.set(s, now.get(s) + 1),
    rows' = if (knows) rows.set(s, now.get(s) + 1) else rows,
    // A command that makes the row leaves an old mark to the next reader.
    marks' = if (knows) marks else marks.union(Set(s)),
    late' = late, phase' = phase, called' = called, cursor' = cursor, end' = end, rounds' = rounds, right' = right,
  }

  action delete(s: int): bool = all {
    now.get(s) > 0,
    now' = now.set(s, -1), rows' = rows.set(s, 0),
    marks' = marks,
    late' = late, phase' = phase, called' = called, cursor' = cursor, end' = end, rounds' = rounds, right' = right,
  }

  pure def stored(r: Store, current: int, row: int): int =
    if (current < 0) 0
    else if (fault == "regress") r.version
    else if (fault == "current") { if (r.version == current) r.version else row }
    else if (r.version > row) r.version else row

  // leave stores the row and lets the mark be, without a look at the commands.
  action store(r: Store, leave: bool): bool = all {
    rows' = rows.set(r.stream, stored(r, now.get(r.stream), rows.get(r.stream))),
    marks' = if (leave and now.get(r.stream) >= 0) marks else if (now.get(r.stream) == r.version or now.get(r.stream) < 0 or fault == "cleared") marks.exclude(Set(r.stream)) else marks,
  }

  // Another process makes the row of a marked stream, and stores it later.
  action make(s: int): bool = all {
    marks.contains(s), late.size() == 0,
    late' = Set({ stream: s, version: now.get(s), walk: false }),
    now' = now, rows' = rows, marks' = marks, phase' = phase, called' = called, cursor' = cursor, end' = end, rounds' = rounds, right' = right,
  }

  action arrive(r: Store, leave: bool): bool = all {
    store(r, leave),
    late' = late.exclude(Set(r)),
    now' = now, phase' = if (r.walk) "walking" else phase, called' = called, cursor' = cursor, end' = end, rounds' = rounds, right' = right,
  }

  action call = all {
    phase == "idle",
    phase' = "walking", called' = now, cursor' = 0, end' = highest(marks), rounds' = 0,
    now' = now, rows' = rows, marks' = marks, late' = late, right' = right,
  }

  def left = marks.filter(s => s > cursor and s <= end)

  action walk = all {
    phase == "walking", left != Set(),
    val s = left.fold(end, (a, b) => if (a < b) a else b)
    all {
      late' = late.union(Set({ stream: s, version: now.get(s), walk: true })),
      cursor' = if (fault == "again") cursor else s,
    },
    phase' = "storing", rounds' = rounds + 1,
    now' = now, rows' = rows, marks' = marks, called' = called, end' = end, right' = right,
  }

  // The page has the rows as they are, and may have some that a command changed
  // after the call.
  action answer = all {
    phase == "walking", left == Set() or fault == "early",
    phase' = "idle",
    right' = streams.forall(s => now.get(s) < 0 or rows.get(s) >= called.get(s)),
    now' = now, rows' = rows, marks' = marks, late' = late, called' = streams.mapBy(_ => 0), cursor' = 0, end' = 0, rounds' = 0,
  }

  action step = any {
    call, walk, answer,
    { nondet s = streams.oneOf() any {
      { nondet knows = Set(true, false).oneOf() commit(s, knows) },
      delete(s), make(s),
    } },
    all { late != Set(), { nondet r = late.oneOf() { nondet leave = Set(true, false).oneOf() arrive(r, leave) } } },
    all { now' = now, rows' = rows, marks' = marks, late' = late, phase' = phase, called' = called, cursor' = cursor, end' = end, rounds' = rounds, right' = right },
  }

  // A row that is not marked is the one of the stream now.
  val exact = streams.forall(s => marks.contains(s) or rows.get(s) == (if (now.get(s) < 0) 0 else now.get(s)))
  val returned = right
  // A reader makes each row at most once.
  val ends = rounds <= streams.size()
  val safety = exact and returned and ends
}
