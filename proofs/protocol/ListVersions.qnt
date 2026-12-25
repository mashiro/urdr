// A Cell keeps the rows of one version of a list while two releases store
// events. The former release does not know this version, so that the Cell marks
// the streams it changes. Nobody waits: the rows of the stored events are made
// beside the commands. A reader takes the rows, the marks and the versions of
// the marked streams at one moment and makes the marked rows itself.
module ListVersions {
  pure val fault = "normal"

  pure val streams = Set(1, 2)
  pure val end = 2
  pure val last = 2

  // A row that was made from a stream at a version. It is right for a later
  // registration too, as long as the stream has this version.
  type Store = { stream: int, version: int, fill: bool }
  type Seen = { rows: int -> int, marks: Set[int], heads: int -> int }

  // What the row of a stream says at a version: 0 is no row. The second event
  // does not change it.
  pure def row(version: int): int =
    if (version <= 0) 0 else if (version == 2) 1 else version

  // -1 for a deleted stream.
  var now: int -> int
  // How often the version was registered, and whether it still is.
  var life: int
  var phase: str
  var rows: int -> int
  var marks: Set[int]
  // The last stream whose stored events have a row.
  var cursor: int
  var sent: Set[Store]
  var seen: List[Seen]
  // Whether the last reader got what the streams were at one moment.
  var right: bool

  action init = all {
    now' = streams.mapBy(_ => 0),
    life' = 0, phase' = "absent",
    rows' = streams.mapBy(_ => 0), marks' = Set(),
    cursor' = 0, sent' = Set(), seen' = [], right' = true,
  }

  action register = all {
    phase == "absent", life < 2,
    life' = life + 1, phase' = "building", cursor' = 0,
    // What a former registration left has another place.
    rows' = if (fault == "reused") rows else streams.mapBy(_ => 0),
    marks' = Set(),
    now' = now, sent' = sent, seen' = seen, right' = right,
  }

  // An operator retires the version while a process may still use it.
  action retire = all {
    phase != "absent",
    phase' = "absent",
    life' = life, rows' = rows, marks' = marks, cursor' = cursor,
    now' = now, sent' = sent, seen' = seen, right' = right,
  }

  // knows tells whether the writer makes rows of this version. It leaves out a
  // row that its command does not change.
  action commit(s: int, knows: bool): bool = {
    val after = now.get(s) + 1
    val same = now.get(s) > 0 and row(after) == row(now.get(s))
    all {
      now.get(s) >= 0, after <= last,
      knows implies phase != "absent",
      now' = now.set(s, after),
      rows' = if (knows and not(same)) rows.set(s, row(after)) else rows,
      marks' = if (not(knows) and phase != "absent" and fault != "unmarked") marks.union(Set(s)) else marks,
      life' = life, phase' = phase, cursor' = cursor, sent' = sent, seen' = seen, right' = right,
    }
  }

  // A deletion clears the versions that are registered.
  action delete(s: int): bool = all {
    now.get(s) > 0,
    now' = now.set(s, -1),
    rows' = if (phase == "absent") rows else rows.set(s, 0),
    marks' = marks,
    life' = life, phase' = phase, cursor' = cursor, sent' = sent, seen' = seen, right' = right,
  }

  // A process of the new release makes the next row of the stored events, or one
  // that is marked.
  action make(fill: bool, s: int): bool = all {
    phase != "absent", sent == Set(),
    if (fill) phase == "building" and s == cursor + 1 and now.get(s) > 0 else marks.contains(s),
    sent' = sent.union(Set({ stream: s, version: now.get(s), fill: fill })),
    now' = now, life' = life, phase' = phase, rows' = rows, marks' = marks, cursor' = cursor, seen' = seen, right' = right,
  }

  // A stream without events is not among the stored ones.
  action skip = all {
    phase == "building", cursor < end, now.get(cursor + 1) <= 0,
    cursor' = cursor + 1,
    now' = now, life' = life, phase' = phase, rows' = rows, marks' = marks, sent' = sent, seen' = seen, right' = right,
  }

  // The rows arrive late, once more, or not at all.
  action store(r: Store, again: bool): bool = {
    val known = phase != "absent" and (r.fill implies phase == "building" and cursor + 1 == r.stream)
    val current = now.get(r.stream) == r.version
    val written = known and (current or fault == "blind")
    all {
      sent' = if (again) sent else sent.exclude(Set(r)),
      rows' = if (written) rows.set(r.stream, row(r.version)) else rows,
      marks' = if (written or known and fault == "cleared") marks.exclude(Set(r.stream))
        else if (known and r.fill and fault != "dropped") marks.union(Set(r.stream))
        else marks,
      cursor' = if (known and r.fill) r.stream else cursor,
      now' = now, life' = life, phase' = phase, seen' = seen, right' = right,
    }
  }

  action finish = all {
    phase == "building", cursor == end or fault == "unfilled",
    phase' = "ready",
    now' = now, life' = life, rows' = rows, marks' = marks, cursor' = cursor, sent' = sent, seen' = seen, right' = right,
  }

  action look = all {
    phase == "ready", seen.length() == 0,
    seen' = [{ rows: rows, marks: marks, heads: now }],
    now' = now, life' = life, phase' = phase, rows' = rows, marks' = marks, cursor' = cursor, sent' = sent, right' = right,
  }

  // The events up to a version stay as they are, so that the reader can make a
  // row of that moment later.
  action answer = all {
    seen.length() == 1,
    val at = seen[0]
    val versions = if (fault == "apart") now else at.heads
    right' = streams.forall(s => row(at.heads.get(s)) == (if (at.marks.contains(s)) row(versions.get(s)) else at.rows.get(s))),
    seen' = [],
    now' = now, life' = life, phase' = phase, rows' = rows, marks' = marks, cursor' = cursor, sent' = sent,
  }

  action step = any {
    register, retire, skip, finish, look, answer,
    { nondet s = streams.oneOf() any {
      { nondet knows = Set(true, false).oneOf() commit(s, knows) },
      delete(s),
      { nondet fill = Set(true, false).oneOf() make(fill, s) },
    } },
    all { sent != Set(), { nondet r = sent.oneOf() { nondet again = Set(true, false).oneOf() store(r, again) } } },
    all { now' = now, life' = life, phase' = phase, rows' = rows, marks' = marks, cursor' = cursor, sent' = sent, seen' = seen, right' = right },
  }

  // Every row that is not marked is the one of the stream now.
  val exact = phase == "ready" implies streams.forall(s => marks.contains(s) or rows.get(s) == row(now.get(s)))
  // A page is what the list was at one moment.
  val moment = right
  val safety = exact and moment
}
