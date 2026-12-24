// A deletion of one stream beside the workers of its shard. Subscriber 0 must
// read every event first and subscriber 1 may miss some. The deletion reads the
// lanes, and commits later although the workers have moved them. It conflicts
// only with a new event and with a subscriber that starts. Another stream of
// the shard can be parked too, and the lane counts both.
module Deletion {
  pure val fault = "normal"

  type Lane = { started: bool, ack: int, end: int, parked: bool, other: bool, count: int }
  type Read = { on: bool, last: int, started: Set[int], parked: Set[int], other: Set[int] }

  pure val names = Set(0, 1)
  pure val noLane: Lane = { started: false, ack: 0, end: 0, parked: false, other: false, count: 0 }
  pure val noRead: Read = { on: false, last: 0, started: Set(), parked: Set(), other: Set() }
  pure def rows(l: Lane): int = (if (l.parked) 1 else 0) + (if (l.other) 1 else 0)

  var last: int
  var gone: bool
  var lanes: int -> Lane
  var read: Read
  // History for the invariant. No step reads it to decide anything.
  var allRead: bool

  action init = all {
    last' = 0,
    gone' = false,
    lanes' = names.mapBy(n => noLane),
    read' = noRead,
    allRead' = true,
  }

  action move(n: int, l: Lane): bool = all {
    lanes' = lanes.set(n, l),
    last' = last,
    gone' = gone,
    read' = read,
    allRead' = allRead,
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
    read' = read,
    allRead' = allRead,
  }

  // A grant reads the parked streams and corrects the count.
  action grant(n: int): bool = {
    val l = lanes.get(n)
    all {
      l.started,
      l.end == 0,
      move(n, { ...l, end: if (l.ack < last) last else 0, count: rows(l) }),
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

  // A worker that lost its lease keeps nothing.
  action expire(n: int): bool = {
    val l = lanes.get(n)
    all { l.end != 0, move(n, { ...l, end: 0 }) }
  }

  // A retry succeeds.
  action unpark(n: int): bool = {
    val l = lanes.get(n)
    all { l.parked, l.end == 0, move(n, { ...l, parked: false, count: l.count - 1 }) }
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
    allRead' = allRead,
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
  }

  // A conflict or a lost process ends the attempt. Another one checks again.
  action abort = all {
    read.on,
    read' = noRead,
    last' = last,
    gone' = gone,
    lanes' = lanes,
    allRead' = allRead,
  }

  action step = any {
    write,
    check,
    erase,
    abort,
    { nondet n = names.oneOf()
      any { start(n), grant(n), ack(n), expire(n), unpark(n), parkOther(n), unparkOther(n) } },
    all { last' = last, gone' = gone, lanes' = lanes, read' = read, allRead' = allRead },
  }

  // The deletion loses no event that subscriber 0 had not read.
  val kept = allRead
  // No failure of the stream stays behind.
  val clean = gone implies names.forall(n => not(lanes.get(n).parked))
  // A pull reads the entries only when the lane counts some.
  val counted = names.forall(n => rows(lanes.get(n)) <= lanes.get(n).count)
  val safety = kept and clean and counted
}
