// A release makes another state of the same events, and declares that the rows of
// a list stay the same. Release 1 makes the rows of version 1. Release 2 makes
// those of version 2 from its own state, and as declared the ones of version 1.
// Commands of both decide on version 1: at most one stream has a place there.
//
// Nobody can tell from the code whether the declaration is right. While the rows
// of version 2 are made from the stored events, each is compared with the stored
// one of version 1. Release 2 serves, and makes rows of version 1, only once
// that has been done for all streams. A command of release 1 leaves the row of
// version 2 outdated, and it is compared again before the next process serves.
//
// Release 2 can also know a new kind of event. The rows of version 1 are the ones
// without it, as release 1 makes them.
module ListStates {
  pure val fault = "normal"

  pure val streams = Set(1, 2)
  // What the events of a stream come to: 0 is no place, 1 is a place, 2 is a place
  // by events that a wrong release 2 takes for none, and 3 is a place that a new
  // kind of event has given up, which only release 2 knows.
  pure val values = Set(0, 1, 2, 3)

  // What a process of release 2 has read to compare, until the stream changes.
  type Taken = { stream: int, value: int, latest: bool }
  pure val nothing: Taken = { stream: 0, value: 0, latest: false }

  var now: int -> int
  // Version 1, with the streams whose row is outdated.
  var rows: int -> int
  var marks: Set[int]
  var taken: Taken
  // The streams that are done, and those of them whose row told nothing.
  var compared: Set[int]
  var skipped: Set[int]
  // The streams that a command has changed since a process of release 2 has
  // started to serve.
  var since: Set[int]
  var ready: bool
  var serving: bool
  // Release 2 has found a stored row that it makes in another way.
  var refused: bool
  // Whether the declaration is right.
  var right: bool

  // The row of version 1 as a release makes it.
  pure def rowOf(release: int, honest: bool, value: int): int =
    if (value == 0) 0
    else if (release == 2 and value == 2 and not(honest)) 0
    else if (release == 2 and value == 3 and fault == "reuse") 0
    else 1

  // Release 1 has served, beside commands of a release that leaves its rows
  // outdated.
  action init = {
    nondet honest = Set(true, false).oneOf()
    nondet held = values.oneOf()
    nondet outdated = Set(Set(), Set(1)).oneOf()
    all {
      now' = Map(1 -> held, 2 -> 0),
      rows' = Map(1 -> if (outdated == Set()) rowOf(1, honest, held) else 0, 2 -> 0), marks' = outdated,
      taken' = nothing, compared' = Set(), skipped' = Set(), since' = Set(), ready' = false, serving' = false, refused' = false, right' = honest,
    }
  }

  def serves(release: int): bool = release == 1 or serving or fault == "early"

  // keep stores events with the row of version 1, or marks it. Only a repair takes
  // a mark away.
  //
  // While the contract has only version 1, a command leaves out a row that stays as
  // it is. When version 2 comes before that command arrives, the Cell refuses it,
  // and it is sent again with the rows for the new contract. With the fault "kept"
  // it is sent as it was, and the Cell takes the row for one that nobody has made.
  action keep(release: int, s: int, value: int): bool = {
    val omitted = fault == "kept" and release == 1 and rows.get(s) == rowOf(1, right, value)
    val makes = not(omitted) and (release == 1 or fault != "undeclared")
    all {
      now' = now.set(s, value),
      rows' = if (makes) rows.set(s, rowOf(release, right, value)) else rows,
      marks' = if (makes) marks else marks.union(Set(s)),
      taken' = if (taken.stream == s) taken.with("latest", false) else taken,
      since' = since.union(Set(s)),
      compared' = if (release == 1 and fault != "once") compared.exclude(Set(s)) else compared,
      skipped' = if (release == 1 and fault != "once") skipped.exclude(Set(s)) else skipped,
      ready' = ready, serving' = serving, refused' = refused, right' = right,
    }
  }

  // A command decides on the rows of version 1.
  action take(release: int, s: int, value: int): bool = all {
    serves(release), now.get(s) == 0, Set(1, 2).contains(value), marks == Set(),
    streams.forall(o => rows.get(o) == 0),
    keep(release, s, value),
  }

  // A command that decides on no list gives up the place, or changes something
  // else. The first release does not store the new kind.
  action other(release: int, s: int, value: int): bool = all {
    serves(release), now.get(s) != 0, value != 3 or now.get(s) == 3 or release == 2,
    keep(release, s, value),
  }

  action read(s: int): bool = all {
    taken == nothing, not(compared.contains(s)),
    taken' = { stream: s, value: now.get(s), latest: true },
    now' = now, rows' = rows, marks' = marks, compared' = compared, skipped' = skipped, since' = since, ready' = ready, serving' = serving, refused' = refused, right' = right,
  }

  // A stream that has changed since is read again. An outdated row tells nothing,
  // and nobody may be there who makes it. Release 2 does not wait for it.
  action compare = all {
    taken != nothing,
    val s = taken.stream
    val same = rows.get(s) == rowOf(2, right, taken.value)
    val differs = if (fault == "stale") not(same) else taken.latest and not(marks.contains(s)) and not(same)
    all {
      refused' = (refused or (differs and fault != "unchecked")),
      compared' = if (taken.latest and (not(differs) or fault == "unchecked")) compared.union(Set(s)) else compared,
      skipped' = if (taken.latest and marks.contains(s)) skipped.union(Set(s)) else skipped,
    },
    taken' = nothing,
    now' = now, rows' = rows, marks' = marks, since' = since, ready' = ready, serving' = serving, right' = right,
  }

  // A process starts to serve, or the release is stopped. The contract keeps that
  // version 2 is ready.
  action start = all {
    not(serving), compared == streams, serving' = true, ready' = true, since' = Set(),
    now' = now, rows' = rows, marks' = marks, taken' = taken, compared' = compared, skipped' = skipped, refused' = refused, right' = right,
  }

  action stop = all {
    serving, serving' = false,
    now' = now, rows' = rows, marks' = marks, taken' = taken, compared' = compared, skipped' = skipped, since' = since, ready' = ready, refused' = refused, right' = right,
  }

  // A process of release 1 makes an outdated row.
  action repair(s: int): bool = all {
    marks.contains(s),
    rows' = rows.set(s, rowOf(1, right, now.get(s))), marks' = marks.exclude(Set(s)),
    now' = now, taken' = taken, compared' = compared, skipped' = skipped, since' = since, ready' = ready, serving' = serving, refused' = refused, right' = right,
  }

  action step = any {
    compare, start, stop,
    { nondet s = streams.oneOf() any {
      read(s), repair(s),
      { nondet release = Set(1, 2).oneOf() { nondet value = values.oneOf() any { take(release, s, value), other(release, s, value) } } },
    } },
    all { now' = now, rows' = rows, marks' = marks, taken' = taken, compared' = compared, skipped' = skipped, since' = since, ready' = ready, serving' = serving, refused' = refused, right' = right },
  }

  def trusted: bool = right or fault == "wrong"

  // With a right declaration release 1 finds one place at most, no command of
  // release 2 leaves a row of version 1 outdated, and release 2 can start.
  // The fault "wrong" is a declaration that is wrong in a way that no stored
  // stream shows: release 1 then decides on rows that are not its own.
  val held = trusted implies streams.filter(s => rowOf(1, right, now.get(s)) != 0).size() <= 1
  // Only stream 1 may have been outdated before.
  val undisturbed = trusted implies not(marks.contains(2))
  val starts = right implies not(refused)
  // A wrong one that a stored row shows is found before a process of release 2
  // serves, unless the row was outdated. Up to the first one all rows of version 1
  // are the ones of release 1.
  val caught = serving implies
    streams.exclude(since).exclude(skipped).forall(s => rows.get(s) == rowOf(2, right, now.get(s)))
  val untouched = not(ready) implies
    streams.forall(s => marks.contains(s) or rows.get(s) == rowOf(1, right, now.get(s)))
  val safety = held and undisturbed and starts and caught and untouched
}
