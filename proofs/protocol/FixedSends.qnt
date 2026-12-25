// Two events of one stream on one lane of an Action that writes nothing before
// it sends. Any worker that ever got an event can still send its request, also
// after its grant ended, and the destination decides each request once. The
// Cell knows only the lane: the checkpoint, how far it has granted, the parked
// stream and the decisions that somebody recorded. A handover gives all of that
// to another owner once, or ends the handler. Handover checks how it stops the
// workers. A restore can take the lane back to a backup that has both events.
// The destination and the requests of former workers stay as they are.
//
// Besides a deletion, an erasure can decide first and remove the events later.
// A ledger outside the backup keeps its decision, and a restore repeats it.
module FixedSends {
  pure val fault = "normal"
  pure val events = Set(1, 2)

  type State = {
    // The checkpoint, the bound of what was granted and the end of the grant.
    after: int, top: int, end: int,
    // The first held version of the parked stream, or zero.
    parked: int, paused: bool,
    // What the workers really got, what the destination decided and what the
    // Cell has recorded of that.
    seen: int, decided: int -> int, known: int -> int,
    gone: Set[int], stray: bool, loose: bool, owner: int, moved: bool, lost: bool,
    // Whether a backup exists or was restored, and whether a former event got a
    // new request after that.
    restored: int, revived: bool,
    // Whether an erasure is decided, which no restore takes back, and whether a
    // restore could not repeat it.
    doomed: bool, stuck: bool
  }
  type Backup = { after: int, top: int, parked: int, owner: int, known: int -> int, gone: Set[int] }
  var s: State
  var backup: Backup
  pure val nothing = { after: 0, top: 0, parked: 0, owner: 1, known: Map(1 -> 0, 2 -> 0), gone: Set() }
  action init = all { backup' = nothing, s' = {
    after: 0, top: 0, end: 0, parked: 0, paused: false,
    seen: 0, decided: Map(1 -> 0, 2 -> 0), known: Map(1 -> 0, 2 -> 0),
    gone: Set(), stray: false, loose: false, owner: 1, moved: false, lost: false, restored: 0, revived: false, doomed: false, stuck: false
  } }

  pure def larger(a: int, b: int): int = if (a > b) a else b
  def held(e: int): bool = s.parked > 0 and e >= s.parked and e <= s.after
  // What the Cell takes for delivered and not passed. A held event counts even
  // if no retry has reached it.
  def delivered(e: int): bool = (e > s.after and e <= s.top) or (held(e) and fault != "park")
  def finished(e: int): bool = s.decided.get(e) != 0 or s.gone.contains(e)
  val erased = s.gone == events
  // No worker gets the events of a decided erasure.
  val shut = erased or (s.doomed and fault != "late")
  val settled = events.forall(e => delivered(e) implies (s.known.get(e) != 0 or s.gone.contains(e)))

  action pull = all {
    not(s.paused), not(shut), s.end == 0, s.parked == 0,
    nondet end = events.oneOf()
    val first = s.restored == 2 and fault != "resend"
    all {
      end > s.after,
      // A worker only asks for the decisions of events from before the restore.
      s' = { ...s, end: end, seen: if (first) s.seen else larger(s.seen, end),
        revived: s.revived or (s.restored == 2 and not(first) and end > s.seen),
        top: if (fault == "shrink") end else larger(s.top, end) }
    }
  }
  // Events of the parked stream go by without a grant.
  action pass = all {
    not(s.paused), not(shut), s.end == 0, s.parked > 0, s.after < 2,
    s' = { ...s, after: s.after + 1 }
  }
  // The grant expires, is returned or is revoked.
  action lose = all {
    s.end > 0,
    s' = { ...s, end: 0, top: if (fault == "release") s.after else s.top }
  }

  // A request arrives, possibly long after its worker lost the event.
  action send = {
    nondet e = events.oneOf()
    nondet outcome = Set(1, 2).oneOf()
    all {
      e <= s.seen, s.decided.get(e) == 0,
      s' = { ...s, decided: s.decided.set(e, outcome) }
    }
  }

  // The rest of a handler failed, so its worker keeps the decision.
  action keep = {
    nondet e = events.oneOf()
    all {
      e > s.after, e <= s.end, s.decided.get(e) != 0, s.known.get(e) == 0,
      s' = { ...s, known: s.known.set(e, s.decided.get(e)) }
    }
  }

  action ack = {
    nondet through = events.oneOf()
    all {
      through > s.after, through <= s.end,
      events.forall(e => (e > s.after and e <= through) implies finished(e)),
      s' = { ...s, after: through, end: 0, top: if (fault == "partial") through else s.top }
    }
  }
  action park = {
    nondet first = events.oneOf()
    all {
      not(shut), first > s.after, first <= s.end,
      events.forall(e => (e > s.after and e < first) implies finished(e)),
      s' = { ...s, after: s.end, end: 0, parked: first }
    }
  }
  action retry = all {
    not(s.paused), not(erased), s.end == 0, s.parked > 0,
    s' = { ...s, seen: if (s.restored == 2) s.seen else larger(s.seen, s.after) }
  }
  action catchUp = all {
    not(s.paused), not(erased), s.end == 0, s.parked > 0, s.parked <= s.seen, finished(s.parked),
    s' = { ...s, parked: if (s.parked < s.after) s.parked + 1 else 0 }
  }

  action pause = s' = { ...s, paused: not(s.paused) }

  // An operator asks the destination about a delivered event and records what
  // it has decided. Finding nothing proves nothing.
  action reconcile = {
    nondet e = events.oneOf()
    nondet found = Set(1, 2).oneOf()
    all {
      not(erased),
      s.paused, s.end == 0 or fault == "busy",
      delivered(e) or fault == "range",
      s.known.get(e) == 0 or fault == "replace",
      found == s.decided.get(e) or (fault == "absent" and s.decided.get(e) == 0) or fault == "replace",
      s' = { ...s, known: s.known.set(e, found), stray: s.stray or not(delivered(e)), loose: s.loose or s.end != 0 }
    }
  }

  // Skips the failed event, and revokes the grant.
  action skip = {
    nondet e = events.oneOf()
    all {
      not(s.paused), not(erased), delivered(e), not(s.gone.contains(e)),
      s.known.get(e) != 0 or fault == "skip",
      s' = { ...s, gone: s.gone.union(Set(e)), end: 0 }
    }
  }
  // Deletes the stream although this Action has not finished it.
  action erase = all {
    not(erased),
    settled or fault == "delete",
    s' = { ...s, gone: events, end: 0, parked: 0 }
  }
  action decide = all {
    not(erased), not(s.doomed),
    settled or fault == "decide",
    s' = { ...s, doomed: true, parked: 0 }
  }
  action sweep = all {
    not(erased), s.doomed,
    s' = { ...s, gone: events, end: 0, parked: 0 }
  }
  // Another owner takes over what the lane says, after all grants have ended.
  // With another destination it would send the same events elsewhere.
  action move = all {
    s.owner == 1, not(erased), s.end == 0,
    s' = { ...s, owner: 2,
      top: if (fault == "bound") s.after else s.top,
      parked: if (fault == "unpark") 0 else s.parked,
      known: if (fault == "forget") events.mapBy(_ => 0) else s.known,
      lost: fault == "forget" and events.exists(e => s.known.get(e) != 0),
      moved: fault == "move" and events.exists(delivered) }
  }
  // Nobody has the handler any more. The former owner first passes all that it
  // was given.
  action retire = all {
    not(erased), s.end == 0,
    not(events.exists(delivered)) or fault == "retire",
    s' = { ...s, gone: events, parked: 0 }
  }

  action copy = all {
    s.restored == 0,
    backup' = { after: s.after, top: s.top, parked: s.parked, owner: s.owner, known: s.known, gone: s.gone },
    s' = { ...s, restored: 1 }
  }
  // The grants after the backup are not in it, so every event that the log kept
  // and the lane has not passed counts as delivered. A decided erasure found
  // every send settled before, and the backup can lack these records. So its
  // repetition must not ask for them.
  action restore = all {
    s.restored == 1,
    backup' = nothing,
    s' = { ...s, restored: 2, paused: true, end: 0,
      after: backup.after, parked: if (s.doomed) 0 else backup.parked, owner: backup.owner, known: backup.known,
      gone: if (s.doomed) events else backup.gone,
      stuck: fault == "again" and s.doomed and events.exists(e => e > backup.after and backup.known.get(e) == 0 and not(backup.gone.contains(e))),
      top: if (fault == "rollback") backup.top else 2 }
  }

  action change = any { pull, pass, lose, send, keep, ack, park, retry, catchUp, pause, reconcile, skip, erase, decide, sweep, move, retire, s' = s }
  action step = any { all { change, backup' = backup }, copy, restore }

  val covered = events.forall(e => (e <= s.seen and (e > s.after or held(e)) and not(s.gone.contains(e))) implies delivered(e))
  val resolved = s.gone.forall(e => e <= s.seen implies s.decided.get(e) != 0)
  val faithful = events.forall(e => s.known.get(e) != 0 implies s.known.get(e) == s.decided.get(e))
  val bounded = not(s.stray)
  val stopped = not(s.loose)
  val fixed = not(s.moved)
  val preserved = not(s.lost)
  val handled = events.forall(e => (e <= s.after and not(held(e))) implies finished(e))
  val once = not(s.revived)
  val repeated = not(s.stuck)
  val safety = covered and resolved and faithful and bounded and stopped and fixed and preserved and handled and once and repeated
}
