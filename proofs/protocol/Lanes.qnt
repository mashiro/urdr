// One shard of a subscriber with two events. A change of the emission contract
// waits for the first one. It reads the lane without a conflict range and adds
// a conflict with a key that is written only by what can take back progress.
// Meanwhile the subscriber handles or parks events, an audit halts a damaged
// lane, an operator clears it, the subscriber starts again, and the control
// record changes with an audit stop or a restore. The deletion of
// a parked stream may remove its entry and leave the count on the lane until the
// next grant, which comes only with another event.
module Lanes {
  pure val fault = "normal"

  // The entries of parked events are stored beside the lane, which has their count.
  type Lane = { state: str, done: int, parked: Set[int], count: int, contract: int }
  // How often each has been written, up to a bound.
  type Writes = { lane: int, back: int, control: int }

  pure val cut = 1
  pure val last = 2
  pure val bound = 5

  var lane: Lane
  var writes: Writes
  var view: { reading: bool, lane: Lane, at: Writes }
  var active: bool
  // History for the invariants. No step reads it to decide anything.
  var handled: Set[int]
  var sound: bool
  var free: bool

  pure val fresh: Lane = { state: "ok", done: 0, parked: Set(), count: 0, contract: 1 }
  pure val none: Writes = { lane: 0, back: 0, control: 0 }
  pure val idle = { reading: false, lane: fresh, at: none }

  action init = all {
    lane' = fresh,
    writes' = none,
    view' = idle,
    active' = false,
    handled' = Set(),
    sound' = true,
    free' = true,
  }

  // Contract 1 is the one that the change waits for.
  pure def passed(l: Lane): bool = and {
    l.state == "ok", l.done >= cut, l.parked == Set(), l.contract == 1,
  }

  // The change looks for entries only if the lane counts some.
  pure def ready(l: Lane): bool =
    if (l.count == 0) passed(l)
    else if (fault == "count") false
    else if (fault == "entries") passed({ ...l, parked: Set() })
    else passed(l)

  action keepChange = all { view' = view, active' = active, sound' = sound, free' = free }

  // write replaces the lane. back is the write conflict with the extra key.
  action write(l: Lane, back: bool): bool = all {
    writes.lane < bound,
    lane' = l,
    writes' = { ...writes, lane: writes.lane + 1, back: writes.back + if (back) 1 else 0 },
    keepChange,
  }

  // An acknowledgement moves the checkpoint and does not add the conflict. The
  // grant before it has corrected the count.
  action ack = all {
    lane.state == "ok", lane.done < last,
    write({ ...lane, done: lane.done + 1, count: lane.parked.size() }, false),
    handled' = handled.union(Set(lane.done + 1)),
  }

  // The new entry adds the conflict, whatever the lane counted before. The fault
  // compares the count with the one that is stored.
  action park = {
    val count = lane.parked.size() + 1
    all {
      lane.state == "ok", lane.done < last,
      write({ ...lane, done: lane.done + 1, parked: lane.parked.union(Set(lane.done + 1)), count: count },
        fault != "park" and (fault == "grown" implies count > lane.count)),
      handled' = handled,
    }
  }

  action retry = all {
    lane.state == "ok",
    lane.parked != Set(),
    write({ ...lane, parked: Set(), count: 0 }, false),
    handled' = handled.union(lane.parked),
  }

  // A deletion that the subscriber may miss removes the entry and writes neither
  // the lane nor the conflict. Nothing is left to handle.
  action delete = all {
    lane.parked != Set(),
    lane' = { ...lane, parked: Set() },
    writes' = writes,
    handled' = handled.union(lane.parked),
    keepChange,
  }

  action halt = all {
    lane.state == "ok",
    write({ ...lane, state: "halted" }, fault != "halt"),
    handled' = handled,
  }

  // An operator deletes the key of a halted lane by hand, so no code of the
  // Cell adds a conflict. The halt before it has done so. The fault deletes the
  // key of a lane that runs.
  action clear = all {
    lane.state == "halted" or (fault == "clear" and lane.state == "ok"),
    write({ ...fresh, state: "missing" }, false),
    handled' = handled,
  }

  // The events have to be handled again after another start.
  action start(c: int): bool = all {
    lane.state == "missing",
    write({ ...fresh, contract: c }, true),
    handled' = Set(),
  }

  // An audit stop, a restore or another change.
  action switch = all {
    writes.control < 1,
    writes' = { ...writes, control: writes.control + 1 },
    lane' = lane, handled' = handled,
    keepChange,
  }

  action read = all {
    not(view.reading), not(active),
    view' = { reading: true, lane: lane, at: writes },
    lane' = lane, writes' = writes, handled' = handled, active' = active, sound' = sound, free' = free,
  }

  val conflict = or {
    writes.back != view.at.back and fault != "snapshot",
    writes.control != view.at.control and fault != "control",
    // The lane itself in the conflict range.
    fault == "tracked" and writes.lane != view.at.lane,
  }
  // Nothing but the lane itself was written, by deliveries that went well.
  val undisturbed = writes == { ...view.at, lane: writes.lane }

  action commit = {
    val commits = ready(view.lane) and not(conflict)
    all {
      view.reading,
      view' = idle,
      active' = commits,
      // The answer is still true at the commit, and the work is done.
      sound' = (sound and (commits implies
        (passed(lane) and handled.contains(cut) and writes.control == view.at.control))),
      free' = (free and not(passed(view.lane) and undisturbed and not(commits))),
      lane' = lane, writes' = writes, handled' = handled,
    }
  }

  action step = any {
    ack, park, retry, delete, halt, clear, switch, read, commit,
    { nondet c = Set(1, 2).oneOf() start(c) },
    all { lane' = lane, writes' = writes, handled' = handled, keepChange },
  }

  // A change becomes active only if everything that it relied on still holds.
  val relied = sound
  // Deliveries do not hold it back, nor does a count of streams that are gone.
  val goesOn = free
  val safety = relied and goesOn
}
