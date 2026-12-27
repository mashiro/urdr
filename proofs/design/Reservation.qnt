// One failed event, an optional handler and possibly a
// required handler after it. Two successive grants cover this event.
// The Cell serializes the timer that a handler sets with revocation, although it
// is on another shard. Expiry abstracts a crash or a failure followed by release.
// Actual timer firing and calls of other systems are outside this model.
module Reservation {
  pure val kinds = Set("timer")
  type Event = {
    fault: str, required: bool, issued: int, grant: int, status: str,
    optionalDone: bool, requiredDone: bool,
    writes: Set[str],
    // Ghost snapshots of writes made by the first worker and all writes
    // visible at the linearization point of completion or operator skip.
    firstWrites: Set[str], atExpiry: Set[str], atClose: Set[str]
  }
  var s: Event

  action initial(f: str, mustRun: bool): bool = {
    s' = {
      fault: f, required: mustRun, issued: 1, grant: 1, status: "open",
      optionalDone: false, requiredDone: false,
      writes: Set(), firstWrites: Set(), atExpiry: Set(), atClose: Set()
    }
  }

  action start(f: str): bool = {
    nondet mustRun = Set(true, false).oneOf()
    initial(f, mustRun)
  }
  action init = start("none")
  // Treat any live grant on the lane as authorizing a delayed old request.
  action initFaultWrongGrant = start("grant")
  // Check authorization before skip, then commit the old request without
  // rechecking event status and the source grant in that transaction.
  action initFaultSkipRace = start("race")
  // Check only the first failed handler when skipping the entire event.
  action initFaultRequired = start("first")
  // Treat skipping an event as implicit cancellation of its existing timer.
  action initFaultEraseTimer = start("erase")

  val live = s.grant > 0 and s.status == "open"
  action expire = all {
    live,
    s' = { ...s, grant: 0, optionalDone: false, requiredDone: false,
      atExpiry: if (s.grant == 1) s.firstWrites else s.atExpiry }
  }
  action reacquire = all {
    s.grant == 0, s.status == "open", s.issued == 1,
    s' = { ...s, issued: 2, grant: 2 }
  }

  // Each operation has a stable key. Both callers can race to create it
  // but only the current grant is authorized, even on a different shard.
  action write(id: int, kind: str): bool = all {
    id <= s.issued, not(s.writes.contains(kind)),
    (live and (id == s.grant or s.fault == "grant")) or
      (s.fault == "race" and s.status == "skipped" and id == s.issued),
    s' = { ...s, writes: s.writes.union(Set(kind)),
      firstWrites: if (id == 1) s.firstWrites.union(Set(kind)) else s.firstWrites }
  }

  // A handler returning urdr.Skip completes only that optional handler.
  action optionalSkip = all {
    live, not(s.optionalDone),
    s' = { ...s, optionalDone: true }
  }
  action doRequired = all {
    live, s.optionalDone, s.required, not(s.requiredDone),
    s' = { ...s, requiredDone: true }
  }
  action acknowledge = all {
    live, s.optionalDone, not(s.required) or s.requiredDone,
    s' = { ...s, status: "passed", grant: 0, atClose: s.writes }
  }

  // Operator skip and an authorized automatic give-up share this atomic
  // boundary. Existing timers may still fire, even after a successful skip.
  action skipEvent = all {
    s.status == "open", not(s.required) or s.fault == "first",
    s' = { ...s, status: "skipped", grant: 0, atClose: s.writes,
      writes: if (s.fault == "erase") s.writes.exclude(Set("timer")) else s.writes }
  }

  action step = any {
    expire, reacquire, optionalSkip, doRequired, acknowledge, skipEvent,
    { nondet id = Set(1, 2).oneOf()
      nondet kind = kinds.oneOf()
      write(id, kind) },
    s' = s
  }

  // No late initial writes by the first grant, no new writes to a closed
  // event and no implicit undo.
  val writesFenced = and {
    (s.issued == 2 or (s.grant == 0 and s.status == "open"))
      implies s.firstWrites == s.atExpiry,
    (s.status != "open") implies s.writes == s.atClose
  }
  // The optional handler cannot discharge another handler's obligation.
  val requiredPreserved = (s.required and s.status != "open")
    implies (s.status == "passed" and s.requiredDone)
  val safety = writesFenced and requiredPreserved

  // A skip after a retry can leave a prior timer intact.
  val noWitness = not(and {
    s.issued == 2, s.status == "skipped", s.writes.contains("timer")
  })

  run optionalHandlerTest = initial("none", true).then(optionalSkip)
    .expect(safety and not(s.requiredDone) and s.status == "open")
    .then(doRequired).then(acknowledge).expect(safety and s.status == "passed")
  run timerAfterSkipTest = initial("none", false).then(write(1, "timer"))
    .then(expire).then(reacquire).then(skipEvent).expect(safety and not(noWitness))
  run lateTimerTest = initial("race", false).then(expire).then(reacquire)
    .then(skipEvent).then(write(2, "timer")).expect(not(writesFenced))
  run staleTimerTest = initial("grant", false).then(expire).then(reacquire)
    .then(write(1, "timer")).expect(not(writesFenced))
}
