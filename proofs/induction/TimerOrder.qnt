// One reaction timer name. Source streams and event versions
// are arbitrary positive integers. Deliveries may arrive in any order.
// The last declaration per event has already been selected. Schedule vs
// cancel is the modeled content fingerprint. Rejections and retries that
// return a saved result have the same effect on the name: no write.
//
// Each update or claim is one Cell transaction. An unbounded, nonreused
// stream version identifies the generation once ownership is fixed.
// All deadlines can be due immediately. One delayed due-index reader can
// retain a ticket across any intervening changes, even a successful claim.
// This covers claiming a firing, not transport, cleanup, or backup restore.
module TimerOrder {
  var owner: int        // 0 before the first change, including a cancellation
  var version: int      // retained after both firing and cancellation
  var registered: bool  // true if the last change was a schedule
  var due: int          // 0 when empty, otherwise the eligible generation
  var ticket: int       // version from a previous read of the due index

  // Independent reference history, never consulted by the implementation.
  var first: int        // source of the first proposal
  var highest: int      // highest version proposed by that source
  var canceled: int     // last effective cancellation by that source
  var fired: int        // last version that acquired a firing right
  var badClaim: bool    // any grant for an obsolete or consumed ticket

  action init = all {
    owner' = 0, version' = 0, registered' = false, due' = 0, ticket' = 0,
    first' = 0, highest' = 0, canceled' = 0, fired' = 0, badClaim' = false
  }

  // A first cancellation binds the source and retains the version even
  // though there is no due entry. An old delivery never clears this bound.
  action update(source: int, v: int, schedule: bool, fault: int): bool = {
    val authorized = owner == 0 or source == owner or fault == 1
    val newer = or {
      v > version,
      fault == 2 and v < version and due == 0,
      fault == 3 and v == version and schedule == registered
    }
    val commit = authorized and newer
    val advances = (first == 0 or first == source) and v > highest
    all {
      source > 0, v > 0,
      owner' = (if (commit) source else owner),
      version' = (if (commit) v else version),
      registered' = (if (commit) schedule else registered),
      due' = (if (commit) (if (schedule) v else 0) else due),
      ticket' = ticket,
      first' = (if (first == 0) source else first),
      highest' = (if (advances) v else highest),
      canceled' = (if (advances and not(schedule)) v else canceled),
      fired' = fired, badClaim' = badClaim
    }
  }

  action keepChange = all {
    owner' = owner, version' = version, registered' = registered,
    first' = first, highest' = highest, canceled' = canceled
  }
  action readDue = all {
    due > 0, keepChange, ticket' = due, due' = due,
    fired' = fired, badClaim' = badClaim
  }

  // Compare and consume the current due generation atomically. A failed
  // comparison leaves the newer reservation and firing history intact.
  action claim(fault: int): bool = {
    val grant = or {
      ticket == due,
      fault == 4 and due > 0,
      fault == 5 and ticket == version
    }
    val invalid = ticket != highest or ticket <= canceled or ticket <= fired
    all {
      ticket > 0, keepChange, ticket' = ticket,
      due' = (if (grant) 0 else due),
      fired' = (if (grant) ticket else fired),
      badClaim' = (badClaim or (grant and invalid))
    }
  }

  action advance(fault: int): bool = any {
    { nondet source = Int.oneOf()
      nondet v = Int.oneOf()
      nondet schedule = Bool.oneOf()
      update(source, v, schedule, fault) },
    readDue, claim(fault)
  }
  action step = advance(0)
  // Admit a newer mutation from a different stream.
  action stepFaultOwner = advance(1)
  // Apply a delayed older version when the slot appears empty.
  action stepFaultLate = advance(2)
  // Reapply an identical Schedule after its firing was already claimed.
  action stepFaultDuplicate = advance(3)
  // Check only that some reservation is still due after a replacement.
  action stepFaultReplacement = advance(4)
  // Compare the last change instead of checking an unconsumed due entry.
  action stepFaultConsumed = advance(5)

  // The first source owns the name. Its newest change remains identifiable.
  // A due entry exists exactly for an uncanceled, unclaimed registration.
  // Grants never repeat and cannot consume another generation.
  val safety = and {
    owner == first, version == highest,
    registered == (highest > canceled),
    due == (if (highest > canceled and highest > fired) highest else 0),
    not(badClaim)
  }

  val inductive = and {
    owner.in(Int), version.in(Int), registered.in(Bool), due.in(Int), ticket.in(Int),
    first.in(Int), highest.in(Int), canceled.in(Int), fired.in(Int), badClaim.in(Bool),
    first >= 0, highest >= 0, (first == 0) == (highest == 0),
    canceled >= 0, canceled <= highest, fired >= 0, fired <= highest,
    ticket >= 0, ticket <= highest,
    safety
  }
}
