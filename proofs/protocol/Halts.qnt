// One subscriber on two shards. Contracts 1 and 2 are fixed groups, 0 is a
// Reactor. An audit reads a page of lanes and halts the damaged ones later. An
// operator clears a damaged or halted lane, also between the two steps. The
// start record stays then. The contract itself can get lost. A change of the
// emission contract looks at the lanes first and at the contract later, and
// tells whether the contract is lost.
module Halts {
  pure val fault = "normal"

  type Lane = { state: str, contract: int }

  pure val shards = Set(1, 2)
  pure val contracts = 0.to(2)
  pure val nobody = 3
  pure val missing: Lane = { state: "missing", contract: 0 }
  pure def running(c: int): Lane = { state: "ok", contract: c }

  var record: int
  var start: int
  var lane: int -> Lane
  var seen: Set[int]
  var owner: int
  // What the change saw first. lost is history: the contract was gone then.
  var asked: { open: bool, first: bool, lost: bool }
  // History for the invariants. No step reads them to decide anything.
  var sound: bool
  var spared: bool
  var told: bool

  pure val idle = { open: false, first: false, lost: false }

  action init = all {
    record' = 0,
    start' = nobody,
    lane' = shards.mapBy(j => missing),
    seen' = Set(),
    owner' = nobody,
    asked' = idle,
    sound' = true,
    spared' = true,
    told' = true,
  }

  val started = start != nobody or shards.exists(j => lane.get(j).state != "missing")
  // A lane or the start record names a fixed group.
  val named = Set(1, 2).contains(start) or shards.exists(j => lane.get(j).contract != 0)

  // c starts the lanes that are missing, or goes on with the others.
  action startLanes(c: int): bool = all {
    lane' = shards.mapBy(j => if (lane.get(j).state == "missing") running(c) else lane.get(j)),
    start' = if (start == nobody) c else start,
    owner' = if (owner == nobody) c else owner,
  }

  action register(c: int): bool = {
    val known = if (fault == "lane") lane.get(1).contract else record
    all {
      record != 0 or not(named) or fault == "lost",
      known == c or (known == 0 and (not(started) or fault == "lane")),
      record' = if (c == 0) record else c,
      startLanes(c),
      sound' = (sound and Set(nobody, c).contains(owner)),
      seen' = seen,
      spared' = spared,
      asked' = asked,
      told' = told,
    }
  }

  action lose = all {
    record != 0,
    record' = 0,
    start' = start,
    lane' = lane,
    seen' = seen,
    owner' = owner,
    sound' = sound,
    spared' = spared,
    asked' = asked,
    told' = told,
  }

  // A Reactor starts with its first grant, without a registration. That grant
  // begins at the first event, so it must not start a lane that was cleared.
  action grant(j: int, c: int): bool = any {
    all {
      lane.get(j) == running(c),
      sound' = (sound and owner == c),
      record' = record,
      start' = start,
      lane' = lane,
      seen' = seen,
      owner' = owner,
      spared' = spared,
      asked' = asked,
      told' = told,
    },
    all {
      c == 0,
      lane.get(j).state == "missing",
      not(started) or fault == "clear",
      startLanes(c),
      sound' = (sound and owner == nobody),
      record' = record,
      seen' = seen,
      spared' = spared,
      asked' = asked,
      told' = told,
    },
  }

  // The damaged row may have lost its contract.
  action damage(j: int): bool = all {
    lane.get(j).state == "ok",
    { nondet c = Set(0, lane.get(j).contract).oneOf()
      lane' = lane.set(j, { state: "bad", contract: c }) },
    record' = record,
    start' = start,
    seen' = seen,
    owner' = owner,
    sound' = sound,
    spared' = spared,
    asked' = asked,
    told' = told,
  }

  action read(j: int): bool = all {
    lane.get(j).state == "bad",
    seen' = seen.union(Set(j)),
    record' = record,
    start' = start,
    lane' = lane,
    owner' = owner,
    sound' = sound,
    spared' = spared,
    asked' = asked,
    told' = told,
  }

  action halt(j: int): bool = {
    val halts = lane.get(j).state == "bad" or fault == "stale"
    all {
      seen.contains(j),
      seen' = seen.exclude(Set(j)),
      lane' = if (halts) lane.set(j, { ...lane.get(j), state: "halted" }) else lane,
      spared' = (spared and (halts implies Set("bad", "halted").contains(lane.get(j).state))),
      record' = record,
      start' = start,
      owner' = owner,
      sound' = sound,
      asked' = asked,
      told' = told,
    }
  }

  action clear(j: int): bool = all {
    Set("bad", "halted").contains(lane.get(j).state),
    lane' = lane.set(j, missing),
    record' = record,
    start' = start,
    seen' = seen,
    owner' = owner,
    sound' = sound,
    spared' = spared,
    asked' = asked,
    told' = told,
  }

  // A registration stores the contract and all lanes at once.
  val lost = Set(1, 2).contains(owner) and record == 0

  // PostgreSQL reads the lanes and the contract in two statements, and a
  // registration can commit between them. FoundationDB reads both at once.
  action look = all {
    not(asked.open),
    asked' = { open: true, first: if (fault == "order") record == 0 else named, lost: lost },
    record' = record,
    start' = start,
    lane' = lane,
    seen' = seen,
    owner' = owner,
    sound' = sound,
    spared' = spared,
    told' = told,
  }

  action tell = {
    val gone = if (fault == "order") named else record == 0
    val damaged = asked.first and gone and fault != "waits"
    all {
      asked.open,
      asked' = idle,
      told' = (told and (damaged implies lost) and (asked.lost implies damaged)),
      record' = record,
      start' = start,
      lane' = lane,
      seen' = seen,
      owner' = owner,
      sound' = sound,
      spared' = spared,
    }
  }

  action step = any {
    { nondet c = contracts.oneOf() register(c) },
    lose,
    look,
    tell,
    { nondet j = shards.oneOf() nondet c = contracts.oneOf() grant(j, c) },
    { nondet j = shards.oneOf() any { damage(j), read(j), halt(j), clear(j) } },
    all {
      record' = record, start' = start, lane' = lane, seen' = seen,
      owner' = owner, sound' = sound, spared' = spared,
      asked' = asked, told' = told,
    },
  }

  // Only the contract that started the subscriber registers and gets grants. A
  // cleared lane starts with a registration.
  val owned = sound
  // An audit halts no lane that was repaired since it read the page.
  val kept = spared
  // A change reports a contract as lost if it is, and only then. A change that
  // took a lost one for a missing registration would wait for ever.
  val reported = told
  val safety = owned and kept and reported
}
