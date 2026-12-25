// An operation gives a group to a new release that splits a handler off. The
// group has two events that every owner can handle, each on a shard of its own,
// and a third one that only the former owner can. A worker of the former
// release goes on after its grant has ended. An operator omits a parked event in
// two steps, which only the former contract allows. Calls of an operation that
// has ended still arrive.
module Handover {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type Grant = { id: int, event: int }

  pure val movable = Set(1, 2)
  pure val last = 3
  pure val none = { id: 0, event: 0 }

  var stage: str
  var number: int
  // The lanes of the group: its owner, whether it is frozen and its grant.
  var owner: int
  var frozen: bool
  var lease: Grant
  var over: bool
  var issued: int
  var work: int -> str
  // An event whose effect has no known outcome, or 0.
  var open: int
  // A parked event whose omission has no result yet, or 0.
  var omission: int
  // The parked events of the group that splits off, and how many shards are done.
  var copied: Set[int]
  var cursor: int
  // What the worker of the former release got last.
  var held: Grant
  // History for the invariants. No step reads them to decide anything.
  var fenced: int
  var parkedAtFence: Set[int]
  var late: bool
  var own: bool

  action init = all {
    stage' = "open", number' = 0,
    owner' = 1, frozen' = false, lease' = none, over' = false, issued' = 0,
    work' = 1.to(last).mapBy(_ => "unread"),
    open' = 0, omission' = 0,
    copied' = Set(), cursor' = 0,
    held' = none,
    fenced' = 0, parkedAtFence' = Set(), late' = false, own' = true,
  }

  action keepOperation = all { stage' = stage, number' = number, copied' = copied, cursor' = cursor, own' = own }
  action keepLanes = all { owner' = owner, frozen' = frozen }
  action keepGrant = all { lease' = lease, over' = over, issued' = issued, held' = held }
  action keepWork = all { work' = work, open' = open, omission' = omission, late' = late }
  action keepFence = all { fenced' = fenced, parkedAtFence' = parkedAtFence }

  action pull(e: int): bool = all {
    owner == 1,
    not(frozen) or fault == "pull",
    lease == none or over,
    issued < 3,
    work.get(e) != "done", omission != e,
    issued' = issued + 1,
    lease' = { id: issued + 1, event: e },
    held' = { id: issued + 1, event: e },
    over' = false,
    keepOperation, keepLanes, keepWork, keepFence,
  }

  action expire = all {
    held != none, not(over),
    over' = true,
    lease' = lease, issued' = issued, held' = held,
    keepOperation, keepLanes, keepWork, keepFence,
  }

  // The transaction of everything that the worker writes because of its event
  // compares the grant.
  val authorized = held != none and (fault == "grant" or (held == lease and not(over)))
  val lateNow = late or held.id <= fenced

  action send = all {
    authorized, open == 0,
    open' = held.event, work' = work, omission' = omission, late' = lateNow,
    keepOperation, keepLanes, keepGrant, keepFence,
  }
  action resolve = all {
    authorized, open == held.event,
    open' = 0, work' = work, omission' = omission, late' = lateNow,
    keepOperation, keepLanes, keepGrant, keepFence,
  }
  action acknowledge(result: str): bool = all {
    authorized,
    result == "done" implies open != held.event,
    work' = work.set(held.event, result), open' = open, omission' = omission, late' = lateNow,
    lease' = none, held' = none, over' = false, issued' = issued,
    keepOperation, keepLanes, keepFence,
  }

  // The worker gives the grant back without a result.
  action release = all {
    authorized,
    lease' = none, held' = none, over' = false, issued' = issued,
    work' = work, open' = open, omission' = omission, late' = lateNow,
    keepOperation, keepLanes, keepFence,
  }

  // An operator begins to omit an event and records the result later. Both
  // compare the contract and whether the group is frozen.
  val decides = owner == 1 and (not(frozen) or fault == "decide")
  action omit(e: int): bool = all {
    decides, omission == 0, open != e, work.get(e) == "parked", lease.event != e or over,
    omission' = e, work' = work, open' = open, late' = late,
    keepOperation, keepLanes, keepGrant, keepFence,
  }
  action confirm = all {
    decides, omission != 0,
    work' = work.set(omission, "done"), omission' = 0, open' = open, late' = late,
    keepOperation, keepLanes, keepGrant, keepFence,
  }

  // What only the former owner can finish.
  val settled = and {
    omission == 0 or fault == "omission",
    work.get(last) == "done" or fault == "required",
    open == 0 or fault == "effect",
  }

  action begin = all {
    Set("open", "aborted").contains(stage), number < 2,
    stage' = "closed", number' = number + 1,
    copied' = copied, cursor' = 0, own' = own,
    keepLanes, keepGrant, keepWork, keepFence,
  }

  // A request names its operation. It can arrive while another one runs.
  action freeze(n: int): bool = all {
    n == number, stage == "closed", settled,
    stage' = "freezing", frozen' = true,
    number' = number, copied' = copied, cursor' = cursor, own' = own, owner' = owner,
    keepGrant, keepWork, keepFence,
  }
  action fence(n: int): bool = all {
    n == number, stage == "freezing",
    lease == none or over or fault == "wait",
    if (settled or fault == "recheck") all {
      stage' = "frozen", frozen' = true,
      lease' = none, over' = over, issued' = issued, held' = held,
      fenced' = issued, parkedAtFence' = movable.filter(e => work.get(e) == "parked"),
    } else all {
      stage' = "closed", frozen' = false,
      keepGrant, keepFence,
    },
    number' = number, copied' = copied, cursor' = cursor, own' = own, owner' = owner,
    keepWork,
  }
  // A page moves one shard. The caller names the cursor that it has seen.
  action move(n: int, seen: int): bool = all {
    n == number, stage == "frozen", cursor < 2,
    seen == cursor or fault == "page",
    copied' = if (work.get(seen + 1) == "parked") copied.union(Set(seen + 1)) else copied,
    cursor' = cursor + 1,
    stage' = stage, number' = number, own' = own,
    keepLanes, keepGrant, keepWork, keepFence,
  }
  action activate(n: int): bool = all {
    n == number or fault == "number", stage == "frozen",
    cursor == 2 or fault == "early",
    stage' = "activated", owner' = 2, frozen' = false,
    number' = number, copied' = copied, cursor' = cursor, own' = (own and n == number),
    keepGrant, keepWork, keepFence,
  }
  action abort(n: int): bool = all {
    n == number or fault == "number", Set("closed", "freezing", "frozen").contains(stage),
    stage' = "aborted", owner' = owner, frozen' = (frozen and fault == "release"),
    copied' = if (fault == "drop") copied else Set(),
    number' = number, cursor' = cursor, own' = (own and n == number),
    keepGrant, keepWork, keepFence,
  }

  action step = any {
    { nondet e = 1.to(last).oneOf() pull(e) },
    expire, send, resolve, release, confirm, begin,
    { nondet e = 1.to(last).oneOf() omit(e) },
    { nondet result = Set("done", "parked").oneOf() acknowledge(result) },
    { nondet n = Set(1, 2).oneOf() any { freeze(n), fence(n), activate(n), abort(n) } },
    { nondet n = Set(1, 2).oneOf() nondet seen = Set(0, 1).oneOf() move(n, seen) },
    all { keepOperation, keepLanes, keepGrant, keepWork, keepFence },
  }

  // Nothing of a grant from before the fence gets into the Cell after it.
  val stopped = not(late)
  // The new owner starts only when no worker counts on its grant any more.
  val alone = owner == 2 implies held == none or over
  // The new owner gets nothing that it cannot finish.
  val finished = owner == 2 implies work.get(last) == "done" and open == 0 and omission == 0
  // It has the parked events, whatever got lost between the pages.
  val kept = stage == "activated" implies copied == parkedAtFence
  // The former owner goes on after an abort, and nothing is left of the other one.
  val returned = Set("open", "closed", "aborted").contains(stage) implies owner == 1 and not(frozen) and copied == Set()
  val named = own
  val safety = stopped and alone and finished and kept and returned and named
}
