// One failed optional Action, one suppression operation
// (operator skip or automatic give-up) and one backup before delivery.
// Source, event, processing ID and operation ID are fixed. The external
// ledger and receiver survive restore. A pending ledger entry has no
// independent evidence here, so recovery must leave the scope isolated.
// A handler returning urdr.Skip is ordinary execution, outside this model.
//
// Tracked path: restore before a first reservation. Effects covers losses
// after sending. Fixed path: an already delivered request needs no local
// attempt row. Its worker can still send after expiry or restore. The
// receiver fixes a key-wide decision. During recovery the fixed contract
// conservatively identifies this one event as potentially sent. No
// liveness guarantee, no assumption that receiver evidence will appear.
module ActionSkip {
  type State = {
    fault: str, fixed: bool, phase: str,
    intent: str, confirmed: bool, covered: bool,
    grant: bool, exposed: bool, known: bool, mark: str, passed: bool,
    // The receiver's decision and a first tracked reservation.
    receiver: bool, reserved: bool,
    // History monitors. No transition reads these to authorize work.
    banned: str, oldPassed: bool, sentAfterBan: bool
  }
  var s: State

  action start(fixed: bool, f: str): bool = s' = {
    fault: f, fixed: fixed, phase: "live",
    intent: "none", confirmed: false, covered: true,
    grant: true, exposed: fixed, known: false, mark: "none", passed: false,
    receiver: false, reserved: false,
    banned: "none", oldPassed: false, sentAfterBan: false
  }
  action init = any { start(true, ""), start(false, "") }
  // Commit a skip without preparing the non-rollback ledger.
  action initFaultIntent = start(false, "intent")
  // Mistake an unresolved intent for an aborted operation.
  action initFaultPending = start(false, "pending")
  // Treat an incomplete recovery interval as an empty ledger.
  action initFaultCoverage = start(false, "coverage")
  // Reopen before installing the confirmed decision in the Cell.
  action initFaultImport = start(false, "import")
  // Lose the delivered upper bound when the old grant expires.
  action initFaultExposure = start(true, "exposure")

  val online = s.phase != "isolated"
  val pending = s.intent != "none" and not(s.confirmed)
  val available = online and not(s.passed) and s.mark == "none"
  action acquire = all {
    available, not(s.grant),
    s' = { ...s, grant: true, exposed: s.exposed or s.fixed }
  }
  action expire = all {
    online, s.grant,
    s' = { ...s, grant: false, exposed: s.exposed and s.fault != "exposure" }
  }
  action firstReservation = all {
    available, s.grant, not(s.fixed), not(s.reserved),
    s' = { ...s, reserved: true, exposed: true, sentAfterBan: s.banned != "none" }
  }
  // Arrival can race any phase. Absence of a result never authorizes skip.
  action arrive = all {
    s.fixed or s.reserved, not(s.receiver),
    s' = { ...s, receiver: true }
  }
  // A live grant or the isolated recovery operation can import evidence.
  action reconcile = all {
    s.grant or s.phase == "isolated", s.receiver, not(s.known),
    s' = { ...s, known: true }
  }

  // Three different commits. Revocation and the unresolved-send check
  // occur in the same Cell transaction as the durable suppression mark.
  action prepare(reason: str): bool = all {
    s.phase == "live", available, s.intent == "none",
    s' = { ...s, intent: reason }
  }
  action suppress = {
    val reason = if (s.intent == "none") "manual" else s.intent
    all {
      s.phase == "live", available, pending or s.fault == "intent",
      not(s.exposed) or s.known,
      s' = { ...s, grant: false, mark: reason, banned: reason }
    }
  }
  action confirm = all {
    s.phase == "live", pending, s.mark == s.intent,
    s' = { ...s, confirmed: true }
  }
  action pass = all {
    online, s.mark != "none", s.confirmed,
    s' = { ...s, mark: "none", passed: true }
  }

  // Restore destroys the Cell marker, cursor, grant and local evidence.
  // The two possible scopes are a complete ledger or an uncovered gap.
  action restore(complete: bool): bool = all {
    s.phase == "live", not(s.reserved),
    s' = { ...s, phase: "isolated", covered: complete, grant: false,
      exposed: false, known: false, mark: "none", passed: false,
      oldPassed: s.passed }
  }
  action reinstate = all {
    s.phase == "isolated", s.covered, s.confirmed, s.mark == "none",
    s' = { ...s, mark: s.intent }
  }
  action reopen = all {
    s.phase == "isolated", not(s.fixed) or s.known,
    (s.covered and
      (s.intent == "none" or (pending and s.fault == "pending") or
       (s.confirmed and (s.mark == s.intent or s.fault == "import"))))
      or (not(s.covered) and s.fault == "coverage"),
    s' = { ...s, phase: "reopened", exposed: s.fixed }
  }

  action step = any {
    acquire, expire, firstReservation, arrive, reconcile,
    prepare("manual"), prepare("automatic"), suppress, confirm, pass,
    restore(false), restore(true), reinstate, reopen, s' = s
  }

  // No skip of a potentially sent effect without a decision. No first
  // reservation can start after the original suppression, even on replay.
  val held = (s.banned != "none" and (s.fixed or s.reserved)) implies
    (s.receiver and (not(online) or s.known))
  // A reopened scope has complete ledger coverage and no pending decision.
  // Preserve the precise reason until passage. An empty local backup
  // cannot override the history of the Cell's original commit.
  val recovered = (s.phase == "reopened") implies and {
    s.covered, not(pending), s.fixed implies s.known,
    (s.banned != "none") implies (s.passed or s.mark == s.banned)
  }
  val safety = held and recovered and not(s.sentAfterBan)
  // The old mark was collected, restored from the ledger and passed again.
  val noWitness = not(s.phase == "reopened" and s.oldPassed and s.passed and
    s.banned == "automatic" and not(s.fixed))

  run giveUpTest = start(false, "").then(prepare("automatic")).then(suppress)
    .then(confirm).then(pass).then(restore(true)).then(reinstate).then(reopen)
    .then(pass).expect(safety and not(noWitness))
  run untrackedTest = start(true, "").then(expire).then(prepare("manual"))
    .then(arrive).then(acquire).then(reconcile).then(suppress).then(confirm)
    .then(restore(true)).then(reinstate).then(reconcile).then(reopen)
    .expect(safety and s.mark == "manual")
  run pendingTest = initFaultPending.then(prepare("manual")).then(suppress)
    .then(restore(true)).then(reopen).then(acquire).then(firstReservation)
    .expect(not(safety) and s.sentAfterBan)
  run gapTest = initFaultCoverage.then(prepare("automatic")).then(suppress)
    .then(confirm).then(pass).then(restore(false)).then(reopen)
    .then(acquire).then(firstReservation).expect(not(safety) and s.sentAfterBan)
  run omittedImportTest = initFaultImport.then(prepare("manual")).then(suppress)
    .then(confirm).then(pass).then(restore(true)).then(reopen)
    .then(acquire).then(firstReservation).expect(not(safety) and s.sentAfterBan)
  run delayedFirstTest = initFaultExposure.then(expire).then(prepare("manual"))
    .then(suppress).then(arrive).expect(not(held))
}
