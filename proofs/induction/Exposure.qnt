// One processing ID, one shard, fixed
// retained history. Ranks are counts in that history, not opaque stamps.
// One transition to a stronger contract. Earlier grants may have exposed
// the entire batch without writing any Step. A delayed external request
// cannot be revoked by either expiry or a change in Group ownership.
module Exposure {
  var endRank: int
  var cursor: int
  var active: int      // end of grant, or zero
  var high: int        // persistent upper bound on delivered work
  var first: int       // first rank subject to new condition, or zero
  var seen: int        // observer: highest old-contract rank actually exposed
  var packet: int      // an arbitrary delayed request authorized before the switch
  var bypass: bool

  action init = all {
    endRank' = 0, cursor' = 0, active' = 0, high' = 0,
    first' = 0, seen' = 0, packet' = 0, bypass' = false
  }
  action keepPast = all {
    seen' = seen, packet' = packet, bypass' = bypass
  }
  action produce = all {
    endRank' = endRank + 1, cursor' = cursor, active' = active, high' = high,
    first' = first, keepPast
  }
  // Receiver lookups do not reveal whether an old worker is about to send.
  action grant(end, delayed) = all {
    active == 0, first == 0, cursor < end, end <= endRank,
    cursor < delayed, delayed <= end, active' = end,
    seen' = (if (end > seen) end else seen), packet' = delayed,
    high' = (if (end > high) end else high), bypass' = bypass,
    first' = first, endRank' = endRank, cursor' = cursor
  }
  // Includes expiry (no progress) and partial acknowledgment. Releasing
  // a grant must not discard the previously exposed unacknowledged suffix.
  action release(p, fault) = all {
    active > 0, cursor <= p, p <= active, active' = 0, cursor' = p,
    high' = (if (fault == 1) p else high), endRank' = endRank, first' = first,
    keepPast
  }
  // Change of owner preserves high. A restored copy of the same log with
  // uncertain grant history conservatively treats all ranks as exposed.
  action migrate(restored, fault) = all {
    first == 0, active' = 0, cursor' = (if (restored) 0 else cursor),
    high' = (if (restored) (if (fault == 3) 0 else endRank)
             else (if (fault == 2) cursor else high)),
    first' = first, endRank' = endRank, keepPast
  }
  // Atomic cut after closing issuance and fencing old rights. Choosing
  // endRank + 1 is always allowed. Backfill requires a disjoint old range.
  action strengthen(startAt, fault) = all {
    first == 0, active == 0, startAt > 0, startAt <= endRank + 1,
    startAt > (if (fault == 4) cursor else high),
    first' = startAt, cursor' = cursor, active' = 0, high' = high, endRank' = endRank, keepPast
  }
  action arrive = all {
    packet > 0, bypass' = (bypass or (first > 0 and packet >= first)),
    endRank' = endRank, cursor' = cursor, active' = active, high' = high,
    first' = first, seen' = seen, packet' = packet
  }
  action transition(fault) = any {
    produce, arrive, migrate(false, fault), migrate(true, fault),
    { nondet end = Int.oneOf()
      nondet delayed = Int.oneOf()
      grant(end, delayed) },
    { nondet p = Int.oneOf()
      release(p, fault) },
    { nondet startAt = Int.oneOf()
      strengthen(startAt, fault) }
  }
  action step = transition(0)
  action stepFaultRelease = transition(1)
  action stepFaultSplit = transition(2)
  action stepFaultRestore = transition(3)
  action stepFaultCursor = transition(4)

  val safety = and {
    not(bypass), (first > 0) implies first > seen
  }
  val inductive = and {
    endRank.in(Int), cursor.in(Int), active.in(Int), high.in(Int),
    first.in(Int), seen.in(Int), packet.in(Int), bypass.in(Bool),
    0 <= cursor, cursor <= high, high <= endRank,
    0 <= active, active <= high, active > 0 implies first == 0,
    0 <= packet, packet <= seen, seen <= high, first >= 0,
    first > 0 implies first > high, safety
  }
}
