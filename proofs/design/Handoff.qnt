// A Split moves processing ID R and leaves O.
// Both need A1, parked behind a cursor at B1. R is mandatory for A1 and
// alone needs View evidence. A later optional event has an unconsumed
// skip mark covering both IDs. They have no ordering or timer dependency.
// One old grant can finish during drain. After fencing, two durable copy
// pages are private until publication. Stuttering models pauses between
// commits. Conflicting administrative changes are excluded, the target
// contract is compatible, and the source epoch and shard stay fixed.
module Handoff {
  type Lane = { parked: bool, waiting: bool, marked: bool }
  type Migration = {
    fault: str, phase: str, old: Lane, dest: Lane,
    oldOwnsR: bool, newOwnsR: bool,
    evidence: bool, saved: bool, timer: bool,
    // History of old-grant commits and Step use. R is done by 1 (old
    // Group) or 2 (new Group). Zero means no completion yet.
    doneBy: int, savedAtFence: bool, timerAtFence: bool,
    ackAtFence: bool, oldPassedFirst: bool, replayed: bool
  }
  var s: Migration

  action initial(f: str, waitForView: bool): bool = {
    s' = {
      fault: f, phase: "running",
      old: { parked: true, waiting: waitForView, marked: true },
      dest: { parked: false, waiting: false, marked: false },
      oldOwnsR: true, newOwnsR: false, evidence: not(waitForView),
      saved: false, timer: false, doneBy: 0,
      savedAtFence: false, timerAtFence: false, ackAtFence: false,
      oldPassedFirst: false, replayed: false
    }
  }
  action start(f: str): bool = {
    nondet waitForView = Set(true, false).oneOf()
    initial(f, waitForView)
  }
  action init = start("none")
  // Copy the scan cursor alone, forgetting the parked head.
  action initFaultPark = start("park")
  // Miss an unconsumed skip mark on the second page.
  action initFaultMark = start("mark")
  // Drop the dependency of R when releasing the wait on O.
  action initFaultWait = start("wait")
  // Start the new owner without removing R from the old contract.
  action initFaultOwner = start("owner")
  // Use the old Group's progress to collect the Step belonging to R.
  action initFaultCollection = start("gc")
  // Trust the old grant without rechecking the source fence.
  action initFaultStale = start("stale")

  val beforeFence = s.phase == "running" or s.phase == "drain"
  val published = s.phase == "split"
  val oldAuthorized = (beforeFence or s.fault == "stale") and s.old.parked

  // Waiting is cleared only after a successful View check by the owner.
  action proveOld = all {
    beforeFence, s.old.waiting,
    s' = { ...s, old: { ...s.old, waiting: false }, evidence: true }
  }
  // Save a non-reproducible Step for (A1, R). Its only possible durable
  // value is the original calculation, represented by the presence bit.
  action saveStep = all {
    beforeFence, s.old.parked, not(s.old.waiting), not(s.saved),
    s' = { ...s, saved: true }
  }
  action oldTimerWrite = all {
    oldAuthorized, not(s.old.waiting), not(s.timer),
    s' = { ...s, timer: true }
  }
  action oldAck = all {
    oldAuthorized, not(s.old.waiting), s.saved,
    s' = { ...s, old: { ...s.old, parked: false }, doneBy: 1 }
  }

  action drain = all {
    s.phase == "running",
    s' = { ...s, phase: "drain" }
  }
  // Outstanding work has finished or the original grant has expired.
  action freeze = all {
    s.phase == "drain",
    s' = { ...s, phase: "sealed", savedAtFence: s.saved,
      timerAtFence: s.timer, ackAtFence: s.doneBy == 1 }
  }
  action copyProgress = all {
    s.phase == "sealed",
    s' = { ...s, phase: "page1",
      dest: { ...s.dest, parked: s.old.parked and s.fault != "park" } }
  }
  action copyMetadata = all {
    s.phase == "page1",
    s' = { ...s, phase: "page2",
      dest: { ...s.dest, waiting: s.old.waiting and s.fault != "wait",
        marked: s.old.marked and s.fault != "mark" } }
  }
  action activate = all {
    s.phase == "page2",
    s' = { ...s, phase: "split", oldOwnsR: s.fault == "owner",
      newOwnsR: true, old: { ...s.old, waiting: false } }
  }

  // O no longer waits for the dependency of R. Its completion must
  // neither advance R nor authorize collection of R's saved result.
  action finishO = all {
    published, s.old.parked, not(s.old.waiting),
    s' = { ...s, old: { ...s.old, parked: false }, oldPassedFirst: s.dest.parked }
  }
  action proveNew = all {
    published, s.dest.waiting,
    s' = { ...s, dest: { ...s.dest, waiting: false }, evidence: true }
  }
  action finishR = all {
    published, s.dest.parked, not(s.dest.waiting),
    s' = { ...s, dest: { ...s.dest, parked: false },
      doneBy: 2, replayed: s.saved }
  }
  action collectStep = all {
    published, s.saved,
    if (s.fault == "gc") not(s.old.parked) else not(s.dest.parked),
    s' = { ...s, saved: false }
  }

  action step = any {
    proveOld, saveStep, oldTimerWrite, oldAck, drain, freeze, copyProgress,
    copyMetadata, activate, finishO, proveNew, finishR, collectStep, s' = s
  }

  // Exactly one visible R contract. A private page never owns work.
  val uniqueOwner = s.oldOwnsR != s.newOwnsR and s.newOwnsR == published
  // The frozen grant cannot change the timer on another shard or Ack.
  val frozen = beforeFence or and {
    s.timerAtFence == s.timer, s.ackAtFence == (s.doneBy == 1)
  }
  // Compare the R lane to actual handler completion, including an Ack
  // during drain. O alone is allowed to proceed without the View.
  val obligations = and {
    (if (published) s.dest.parked else s.old.parked) == (s.doneBy == 0),
    (s.doneBy != 0) implies s.evidence,
    published implies and {
      s.dest.marked, s.old.marked, not(s.old.waiting),
      s.dest.waiting == not(s.evidence)
    }
  }
  // A pre-fence Step must survive until R passes. Redelivery on the new
  // side consumes the old value even if O already passed and crashed.
  val stepLifetime = s.savedAtFence implies and {
    (s.doneBy == 0) implies s.saved, (s.doneBy == 2) implies s.replayed
  }
  val safety = uniqueOwner and frozen and obligations and stepLifetime
  val noWitness = not(s.savedAtFence and s.oldPassedFirst and s.replayed and s.doneBy == 2)

  run movedStepTest = initial("none", false).then(saveStep).then(drain).then(freeze)
    .then(copyProgress).then(copyMetadata).then(activate).then(finishO)
    .expect(safety and s.saved and s.dest.parked)
    .then(finishR).then(collectStep).expect(safety and not(noWitness))
  run onlyRWaitsTest = initial("none", true).then(drain).then(freeze)
    .then(copyProgress).then(copyMetadata).then(activate).then(finishO)
    .expect(safety and s.dest.waiting and not(s.evidence))
    .then(proveNew).then(finishR).expect(safety and s.doneBy == 2)
  run drainAckTest = initial("none", false).then(drain).then(saveStep).then(oldAck)
    .then(freeze).then(copyProgress).then(copyMetadata).then(activate)
    .expect(safety and not(s.dest.parked) and s.doneBy == 1)
  run staleAckTest = initial("stale", false).then(saveStep).then(drain).then(freeze)
    .then(copyProgress).then(copyMetadata).then(activate).then(oldAck)
    .expect(not(frozen))
}
