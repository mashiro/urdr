// A deletion of one stream beside the workers of its shard. Subscriber 0 must
// read every event first and subscriber 1 may miss some. The deletion reads the
// lanes, and commits later although the workers have moved them. It conflicts
// only with a new event and with a subscriber that starts. Another stream of
// the shard can be parked too, and the lane counts both.
//
// A pull also reads first and commits later. It conflicts with every write to
// its lane, but the deletion writes none. So a retry conflicts with the removal
// of its entry as well. A grant of new events that was read before the deletion
// can still commit after it, as an outstanding grant can hold deleted events.
//
// A command that only reads the stream writes nothing that the deletion reads.
// The deletion changes a mark that such a command compares when it commits: the
// head of the stream, or a row that the command locks after its reads.
module Deletion {
  pure val fault = "normal"

  // end is the last event of a grant, and retry a grant of the parked stream.
  type Lane = { started: bool, ack: int, end: int, retry: bool, parked: bool, other: bool, count: int }
  type Pull = { on: bool, last: int, parked: bool, other: bool }
  type Read = { on: bool, last: int, started: Set[int], parked: Set[int], other: Set[int] }

  pure val names = Set(0, 1)
  pure val noLane: Lane = { started: false, ack: 0, end: 0, retry: false, parked: false, other: false, count: 0 }
  pure val noPull: Pull = { on: false, last: 0, parked: false, other: false }
  pure val noRead: Read = { on: false, last: 0, started: Set(), parked: Set(), other: Set() }
  pure def rows(parked: bool, other: bool): int = (if (parked) 1 else 0) + (if (other) 1 else 0)

  var last: int
  var gone: bool
  var lanes: int -> Lane
  var pulls: int -> Pull
  var read: Read
  // How often a deletion has changed the mark, and what a command saw that has
  // read the stream and not committed yet. It is -1 without such a command.
  var mark: int
  var seen: int
  // History for the invariants. No step reads it to decide anything.
  var allRead: bool
  var retriedGone: bool
  var outlived: bool

  action init = all {
    last' = 0,
    gone' = false,
    lanes' = names.mapBy(n => noLane),
    pulls' = names.mapBy(n => noPull),
    read' = noRead,
    allRead' = true,
    retriedGone' = false,
    mark' = 0,
    seen' = -1,
    outlived' = false,
  }

  // Every write to a lane ends a pull that has read it.
  action move(n: int, l: Lane): bool = all {
    lanes' = lanes.set(n, l),
    pulls' = pulls.set(n, noPull),
    last' = last,
    gone' = gone,
    read' = read,
    allRead' = allRead,
    retriedGone' = retriedGone,
    mark' = mark,
    seen' = seen,
    outlived' = outlived,
  }

  action start(n: int): bool = all {
    not(lanes.get(n).started),
    move(n, { ...noLane, started: true }),
  }

  // A command reads the head, so it conflicts with a deletion.
  action write = all {
    not(gone),
    last < 2,
    last' = last + 1,
    gone' = gone,
    lanes' = lanes,
    pulls' = pulls,
    read' = read,
    allRead' = allRead,
    retriedGone' = retriedGone,
    mark' = mark,
    seen' = seen,
    outlived' = outlived,
  }

  // A command on another stream reads this one, or a refusal of this one does.
  action look = all {
    seen == -1,
    not(gone),
    last > 0,
    mark' = mark,
    seen' = mark,
    outlived' = outlived,
    last' = last,
    gone' = gone,
    lanes' = lanes,
    pulls' = pulls,
    read' = read,
    allRead' = allRead,
    retriedGone' = retriedGone,
  }

  // The commit takes place at once with the comparison. Otherwise the command
  // starts over and is refused.
  action decide = all {
    seen != -1,
    mark' = mark,
    seen' = -1,
    outlived' = (outlived or gone and (seen == mark or fault == "look")),
    last' = last,
    gone' = gone,
    lanes' = lanes,
    pulls' = pulls,
    read' = read,
    allRead' = allRead,
    retriedGone' = retriedGone,
  }

  action pull(n: int): bool = {
    val l = lanes.get(n)
    all {
      l.started,
      l.end == 0,
      not(l.retry),
      not(pulls.get(n).on),
      pulls' = pulls.set(n, { on: true, last: last, parked: l.parked, other: l.other }),
      last' = last,
      gone' = gone,
      lanes' = lanes,
      read' = read,
      allRead' = allRead,
      retriedGone' = retriedGone,
      mark' = mark,
      seen' = seen,
      outlived' = outlived,
    }
  }

  // A pull has read the parked streams, and its commit corrects the count.
  action grant(n: int): bool = {
    val l = lanes.get(n)
    val p = pulls.get(n)
    all {
      p.on,
      move(n, { ...l, end: if (l.ack < p.last) p.last else 0, count: rows(p.parked, p.other) }),
    }
  }

  action grantRetry(n: int): bool = {
    val l = lanes.get(n)
    val p = pulls.get(n)
    all {
      p.on,
      p.parked,
      l.parked or fault == "retry",
      lanes' = lanes.set(n, { ...l, retry: true, count: rows(p.parked, p.other) }),
      pulls' = pulls.set(n, noPull),
      last' = last,
      gone' = gone,
      read' = read,
      allRead' = allRead,
      retriedGone' = (retriedGone or gone),
      mark' = mark,
      seen' = seen,
      outlived' = outlived,
    }
  }

  // An acknowledgement that parks the stream looks for its deletion.
  action ack(n: int): bool = {
    val l = lanes.get(n)
    all {
      l.end != 0,
      any {
        move(n, { ...l, ack: l.end, end: 0 }),
        all {
          not(l.parked),
          not(gone) or fault == "park",
          move(n, { ...l, ack: l.end, end: 0, parked: true, count: l.count + 1 }),
        },
      },
    }
  }

  // A retry succeeds or fails again. It changes nothing if the deletion removed
  // the entry meanwhile.
  action ackRetry(n: int): bool = {
    val l = lanes.get(n)
    all {
      l.retry,
      any {
        all { l.parked, move(n, { ...l, retry: false, parked: false, count: l.count - 1 }) },
        move(n, { ...l, retry: false }),
      },
    }
  }

  // A worker that lost its lease keeps nothing.
  action expire(n: int): bool = {
    val l = lanes.get(n)
    all { l.end != 0 or l.retry, move(n, { ...l, end: 0, retry: false }) }
  }

  // The deletion relies on lanes that never move back.
  action back(n: int): bool = all {
    fault == "back",
    lanes.get(n).started,
    move(n, { ...noLane, started: true }),
  }

  action parkOther(n: int): bool = {
    val l = lanes.get(n)
    all { l.started, not(l.other), move(n, { ...l, other: true, count: l.count + 1 }) }
  }

  action unparkOther(n: int): bool = {
    val l = lanes.get(n)
    all { l.other, move(n, { ...l, other: false, count: l.count - 1 }) }
  }

  val required = lanes.get(0)
  val unread = required.started and (required.ack < last or required.parked)

  // The deletion sees one version of the shard and refuses unread events.
  action check = all {
    not(read.on),
    not(gone),
    last > 0,
    not(unread),
    read' = { on: true, last: last, started: names.filter(n => lanes.get(n).started),
      parked: names.filter(n => lanes.get(n).parked), other: names.filter(n => lanes.get(n).other) },
    last' = last,
    gone' = gone,
    lanes' = lanes,
    pulls' = pulls,
    allRead' = allRead,
    retriedGone' = retriedGone,
    mark' = mark,
    seen' = seen,
    outlived' = outlived,
  }

  // It removes the entry of the stream without looking whether there is one,
  // and leaves the count to the next grant.
  action erase = all {
    read.on,
    last == read.last or fault == "event",
    names.filter(n => lanes.get(n).started) == read.started or fault == "start",
    gone' = true,
    lanes' = names.mapBy(n => {
      val l = lanes.get(n)
      if (n == 0) l
      else if (fault == "seen" and not(read.parked.contains(n))) l
      else if (fault == "count") { ...l, parked: false, count: if (read.other.contains(n)) 1 else 0 }
      else { ...l, parked: false }
    }),
    read' = noRead,
    allRead' = (allRead and not(unread)),
    last' = last,
    pulls' = pulls,
    retriedGone' = retriedGone,
    mark' = if (fault == "mark") mark else mark + 1,
    seen' = seen,
    outlived' = outlived,
  }

  // A conflict or a lost process ends the attempt. Another one checks again.
  action abort = all {
    read.on,
    read' = noRead,
    last' = last,
    gone' = gone,
    lanes' = lanes,
    pulls' = pulls,
    allRead' = allRead,
    retriedGone' = retriedGone,
    mark' = mark,
    seen' = seen,
    outlived' = outlived,
  }

  action step = any {
    write,
    look,
    decide,
    check,
    erase,
    abort,
    { nondet n = names.oneOf()
      any { start(n), pull(n), grant(n), grantRetry(n), ack(n), ackRetry(n), expire(n), back(n),
        parkOther(n), unparkOther(n) } },
    all { last' = last, gone' = gone, lanes' = lanes, pulls' = pulls, read' = read, allRead' = allRead,
      retriedGone' = retriedGone, mark' = mark,
      seen' = seen, outlived' = outlived },
  }

  // The deletion loses no event that subscriber 0 had not read.
  val kept = allRead
  // No failure of the stream stays behind.
  val clean = gone implies names.forall(n => not(lanes.get(n).parked))
  // A pull reads the entries only when the lane counts some.
  val counted = names.forall(n => rows(lanes.get(n).parked, lanes.get(n).other) <= lanes.get(n).count)
  // No worker gets a retry of a deleted stream.
  val fresh = not(retriedGone)
  // No decision that read the stream is stored after its deletion.
  val whole = not(outlived)
  val safety = kept and clean and counted and fresh and whole
}
