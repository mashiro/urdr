// Two owners compete
// for one value. Each may release all its claims once, invalidating the
// current generation immediately. A cleanup batch contains one old entry.
// One claim command ID per owner per generation. Retrying after a collision
// keeps this ID, reacquiring after a release uses a new ID. One successful
// claim writes one event. The release command's own outcome, other values,
// multi-claim transactions, TTLs and progress of cleanup are abstracted.
module Unique {
  type Claim = { stream: str, generation: int }
  pure val owners = Set("A", "B")
  pure val empty = { stream: "A", generation: -1 }

  var fault: str
  var generation: str -> int
  var forward: Claim
  var reverse: Set[Claim]
  var outcomes: Set[Claim]
  var events: Set[Claim]

  // One speculative transaction can race a claim by another stream.
  var pending: Claim
  // Ghost observations of unrecorded collisions and delayed cleanup.
  var collided: Set[Claim]
  var cleanedAfterReuse: bool

  action start(f) = all {
    fault' = f, generation' = owners.mapBy(_ => 0),
    forward' = empty, reverse' = Set(), outcomes' = Set(), events' = Set(),
    pending' = empty, collided' = Set(), cleanedAfterReuse' = false
  }
  action init = start("none")
  // Commit a speculative free result without checking for a new owner.
  action initFaultClaim = start("claim")
  // Treat AlreadyExists on a collision as a durable decision.
  action initFaultCollision = start("collision")
  // Cleanup compares only stream ID and can remove its newer generation.
  action initFaultCleanup = start("cleanup")
  // Commit an event and outcome but omit the reverse index entry.
  action initFaultReverse = start("reverse")

  def current(s) = { stream: s, generation: generation.get(s) }
  def live(c) = c == current(c.stream)

  action keepHistory = all {
    outcomes' = outcomes, events' = events, collided' = collided
  }
  action keepIndex = all {
    forward' = forward, reverse' = reverse, cleanedAfterReuse' = cleanedAfterReuse
  }
  action prepare(s) = all {
    pending == empty, not(live(forward)), not(current(s).in(outcomes)),
    pending' = current(s), generation' = generation, fault' = fault,
    keepIndex, keepHistory
  }
  action attempt(c, delayed) = all {
    live(c), not(c.in(outcomes)),
    fault' = fault, generation' = generation,
    pending' = if (delayed) empty else pending,
    cleanedAfterReuse' = cleanedAfterReuse,
    if (not(live(forward)) or (delayed and fault == "claim")) all {
      events' = events.union(Set(c)), outcomes' = outcomes.union(Set(c)),
      forward' = c, reverse' = if (fault == "reverse") reverse else reverse.union(Set(c)),
      collided' = collided
    } else all {
      // AlreadyExists alone is no proof of a recorded refusal. A later
      // attempt with exactly this ID can succeed after the owner releases.
      collided' = collided.union(Set(c)), events' = events,
      outcomes' = if (fault == "collision") outcomes.union(Set(c)) else outcomes,
      forward' = forward, reverse' = reverse
    }
  }
  // The old forward and reverse entries can remain until overwritten or
  // cleaned. Advancing the generation is sufficient for logical release.
  action release = all {
    live(forward), forward.generation == 0,
    generation' = generation.set(forward.stream, 1),
    fault' = fault, pending' = pending, keepIndex, keepHistory
  }
  action cleanup(c) = {
    val remove = forward == c or (fault == "cleanup" and forward.stream == c.stream)
    all {
      c.in(reverse), not(live(c)), fault' = fault,
      generation' = generation, pending' = pending, keepHistory,
      reverse' = reverse.exclude(Set(c)), forward' = if (remove) empty else forward,
      cleanedAfterReuse' = (cleanedAfterReuse or live(forward))
    }
  }

  action step = any {
    { nondet s = owners.oneOf()
      prepare(s) },
    { nondet s = owners.oneOf()
      attempt(current(s), false) },
    all { pending != empty, attempt(pending, true) },
    release,
    { nondet s = owners.oneOf()
      cleanup({ stream: s, generation: 0 }) },
    // A process can abandon an obsolete read or simply do nothing.
    all {
      fault' = fault, generation' = generation, keepHistory, keepIndex,
      pending' = if (pending != empty and (not(live(pending)) or pending.in(outcomes)))
        empty else pending
    },
    all { fault' = fault, generation' = generation, pending' = pending, keepHistory, keepIndex }
  }

  // Infer the entitled owners from committed events independently of either
  // index. No more than one entitlement survives. Both indexes must honor it,
  // even if a cleanup for an earlier generation commits after a new claim.
  val entitled = events.filter(c => live(c))
  val exclusive = entitled.size() <= 1
  val indexed = (if (live(forward)) Set(forward) else Set()) == entitled and
    reverse.filter(c => live(c)) == entitled and reverse.subseteq(events)
  val safety = exclusive and indexed and outcomes == events
  // A losing ID wins after release and a stale cleanup runs after reuse.
  val noWitness = not(cleanedAfterReuse and events.intersect(collided).size() > 0)
}
