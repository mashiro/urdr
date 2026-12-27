// One subscriber on two shards. Contracts 1 and 2 are fixed groups, 0 is a
// Reactor. Damage can take a lane or the contract, and the start record stays
// then. A change of the emission contract looks at the lanes first and at the
// contract later, and tells whether the contract is lost.
//
// The start record is of FoundationDB. Without it, a Reactor that lost every
// lane looks new, and it starts again on PostgreSQL.
module Registrations {
  pure val fault = "normal"

  // A lane has the contract that started it, or nobody when it is missing.
  type State = {
    record: int,
    start: int,
    lane: int -> int,
    owner: int,
    // What the change saw first. lost is history: the contract was gone then.
    asked: { open: bool, first: bool, lost: bool },
    // History for the invariants. No step reads them to decide anything.
    gone: Set[int],
    sound: bool,
    told: bool
  }
  var s: State

  pure val shards = Set(1, 2)
  pure val contracts = 0.to(2)
  pure val nobody = 3
  pure val idle = { open: false, first: false, lost: false }

  action init = s' = {
    record: 0, start: nobody, lane: shards.mapBy(_ => nobody), owner: nobody,
    asked: idle, gone: Set(), sound: true, told: true
  }

  val missing = shards.filter(j => s.lane.get(j) == nobody)
  val started = s.start != nobody or missing != shards
  // A lane or the start record names a fixed group.
  val named = Set(1, 2).contains(s.start) or shards.exists(j => Set(1, 2).contains(s.lane.get(j)))
  // All lanes start together, and none starts again.
  val startable = missing == Set() or not(started) or fault == "again"

  def running(c: int): State = { ...s,
    lane: shards.mapBy(j => if (missing.contains(j)) c else s.lane.get(j)),
    start: if (s.start == nobody) c else s.start,
    owner: if (s.owner == nobody) c else s.owner
  }

  action register(c: int): bool = {
    val known = if (fault == "lane") s.lane.get(1) else s.record
    all {
      startable,
      s.record != 0 or not(named) or fault == "lost",
      known == c or (known.in(Set(0, nobody)) and (not(started) or fault == "lane")),
      s' = { ...running(c), record: if (c == 0) s.record else c, sound: s.sound and s.owner.in(Set(nobody, c)) }
    }
  }

  action lose = all {
    s.record != 0,
    s' = { ...s, record: 0 }
  }

  action take(j: int): bool = all {
    s.lane.get(j) != nobody,
    s' = { ...s, lane: s.lane.set(j, nobody), gone: s.gone.union(Set(j)) }
  }

  // A Reactor starts with its first grant, without a registration.
  action grant(j: int, c: int): bool = any {
    all {
      s.lane.get(j) == c,
      s' = { ...s, sound: s.sound and s.owner == c }
    },
    all {
      c == 0,
      s.lane.get(j) == nobody,
      startable,
      s' = { ...running(c), sound: s.sound and s.owner.in(Set(nobody, c)) }
    }
  }

  // A registration stores the contract and all lanes at once.
  val lost = Set(1, 2).contains(s.owner) and s.record == 0

  // PostgreSQL reads the lanes and the contract in two statements, and a
  // registration can commit between them. FoundationDB reads both at once.
  action look = all {
    not(s.asked.open),
    s' = { ...s, asked: { open: true, first: if (fault == "order") s.record == 0 else named, lost: lost } }
  }

  action tell = {
    val absent = if (fault == "order") named else s.record == 0
    val damaged = s.asked.first and absent and fault != "waits"
    all {
      s.asked.open,
      s' = { ...s, asked: idle, told: s.told and (damaged implies lost) and (s.asked.lost implies damaged) }
    }
  }

  action step = any {
    { nondet c = contracts.oneOf() register(c) },
    lose,
    look,
    tell,
    { nondet j = shards.oneOf() nondet c = contracts.oneOf() grant(j, c) },
    { nondet j = shards.oneOf() take(j) },
    s' = s
  }

  // Only the contract that started the subscriber registers and gets grants.
  val owned = s.sound
  // Nobody chooses another position for a lane that is lost.
  val stays = s.gone.subseteq(missing)
  // A change reports a contract as lost if it is, and only then. A change that
  // took a lost one for a missing registration would wait for ever.
  val reported = s.told
  val safety = owned and stays and reported
}
