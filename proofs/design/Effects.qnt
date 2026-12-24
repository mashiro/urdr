// One optional Action on a surviving
// event. Y and Z denote mutually exclusive effects. Each fixes its target,
// request, namespace and original epoch. Two packet slots allow either
// arrival order. Only tracked sends store attempt IDs in the Cell.
//
// Assumptions: serializable Cell updates, permanent destination decisions
// per key, and trustworthy recovery evidence when available. The receiver
// and transport survive ONE rollback of the sender. No clocks, TTLs,
// operator overrides, distributed transaction, or guarantee of progress.
module Effects {
  type State = {
    fault: str, tracked: bool, stage: str,
    choice: str, attempt: int, status: str, done: bool,
    keys: int -> str, wire: int -> str, decisions: str -> str,
    oldChoice: str, oldAttempt: int, staleWrite: bool
  }
  var e: State

  // keys and wire describe packets outside the Cell. Sent includes a
  // caller paused immediately before I/O. A lost reservation response can
  // leave such a slot indefinitely unresolved. old* are history variables,
  // available to the recovery action only through external evidence.
  action start(tracked: bool, fault: str): bool = e' = {
    fault: fault, tracked: tracked, stage: "Serving",
    choice: if (tracked) "" else "Y", attempt: 0, status: "None", done: false,
    keys: Map(1 -> "", 2 -> ""), wire: Map(1 -> "", 2 -> ""),
    decisions: Map("" -> "None", "Y" -> "None", "Z" -> "None"),
    oldChoice: "", oldAttempt: 0, staleWrite: false
  }

  action init = any { start(true, ""), start(false, "") }
  // Treat a rejection of just attempt 2 as a durable business rejection.
  action initFaultRefusal = start(true, "refusal")
  // Allow an expired worker to record the response to a previous attempt.
  action initFaultStale = start(true, "stale")
  // Reopen without importing the lost dynamic Step and its result.
  action initFaultBranch = start(true, "branch")
  // Mistake absence of a tracked attempt for absence of possible sends.
  action initFaultSkip = start(false, "skip")

  val serving = e.stage == "Serving" or e.stage == "Reopened"
  val active = serving and not(e.done)
  val resolved = e.status == "Accepted" or e.status == "Rejected"

  // Concurrent proposals (including recomputed replies) can only win once.
  action choose(key: str): bool = all {
    active, e.tracked, e.choice == "",
    e' = e.with("choice", key)
  }

  // Tracked: reserve the complete request and grant one caller the right
  // to transmit. Fixed contract: delivery alone expands the unacked range,
  // represented by Unknown, with no Step or attempt record.
  action issue = {
    val slot = if (e.wire.get(1) == "") 1 else 2
    all {
      active, e.choice != "", e.wire.get(slot) == "",
      e.status == "None" or e.status == "Unknown",
      e' = { ...e, keys: e.keys.set(slot, e.choice),
        wire: e.wire.set(slot, "Sent"),
        attempt: if (e.tracked) slot else 0,
        status: if (e.tracked) "InFlight" else "Unknown" }
    }
  }

  // Only a key-wide decision binds all earlier and later attempts.
  // A refusal of one attempt leaves the original request admissible.
  // A duplicate-only response does not disclose the stored decision.
  action arrive(slot: int, reply: str): bool = {
    val key = e.keys.get(slot)
    val previous = e.decisions.get(key)
    val proof = reply == "Accepted" or reply == "Rejected"
    all {
      e.wire.get(slot) == "Sent",
      reply != "Duplicate" or previous != "None",
      e' = { ...e, wire: e.wire.set(slot, if (proof) "Proof" else reply),
        decisions: if (proof and previous == "None")
          e.decisions.set(key, reply) else e.decisions }
    }
  }

  // Loss of authority or a timeout leaves transmission possible.
  action expire = all {
    active, e.status == "InFlight",
    e' = e.with("status", "Unknown")
  }

  action receive(slot: int): bool = {
    val response = e.wire.get(slot)
    val current = e.attempt == slot
    val mistake = e.fault == "refusal" and slot == 2 and response == "Refused"
    all {
      active, e.status == "InFlight",
      current or (e.fault == "stale" and response == "Proof"),
      response != "", response != "Sent",
      e' = { ...e, staleWrite: not(current),
        status: if (response == "Proof") e.decisions.get(e.choice)
          else if (mistake) "Rejected" else "Unknown" }
    }
  }

  // A fresh grant or a reconciliation-only operation can consult the
  // receiver. Neither a missing record nor a duplicate code is a decision.
  action reconcile = all {
    active, e.status == "Unknown",
    e.decisions.get(e.choice) != "None",
    e' = e.with("status", e.decisions.get(e.choice))
  }

  // done represents Ack or operational skip. Only a proven rejection
  // permits compensation. Stopping before the initial reservation is safe.
  action finish = all {
    active,
    resolved or e.status == "None" or (e.fault == "skip" and e.attempt == 0),
    e' = e.with("done", true)
  }

  // Return to a backup before branch selection. Already authorized
  // packets can still arrive, including during isolation. Incomplete
  // evidence can leave the scope closed indefinitely.
  action rollback = all {
    e.stage == "Serving", e.wire.get(1) != "",
    e' = { ...e, stage: "Isolated", choice: "", attempt: 0, status: "None",
      done: false, oldChoice: e.choice, oldAttempt: e.attempt }
  }

  // Import into a private staging area. Normal execution cannot consume
  // the partially recovered tuple. No synthetic attempt for a fixed send.
  action stageEvidence = all {
    e.stage == "Isolated",
    e' = { ...e, stage: "Staged", choice: e.oldChoice, attempt: e.oldAttempt }
  }

  action reopen = all {
    e.stage == "Staged", e.decisions.get(e.choice) != "None",
    e' = if (e.fault == "branch")
      { ...e, stage: "Reopened", choice: "", attempt: 0 }
    else { ...e, stage: "Reopened", status: e.decisions.get(e.choice) }
  }

  action step = any {
    choose("Y"), choose("Z"), issue, expire, reconcile, finish,
    rollback, stageEvidence, reopen,
    {
      nondet slot = Set(1, 2).oneOf()
      nondet reply = Set("Accepted", "Rejected", "Refused", "Duplicate").oneOf()
      arrive(slot, reply)
    },
    receive(1), receive(2),
    e' = e
  }

  // An exclusive branch is never changed on redelivery, even after restore.
  val exclusive = e.keys.get(2) == "" or e.keys.get(1) == e.keys.get(2)
  // No compensation or success without a binding decision. No stale write.
  val justified = not(e.staleWrite) and
    (resolved implies e.status == e.decisions.get(e.choice))
  // No passing an unresolved delivery, even with zero local attempt rows.
  val held = (e.done and e.keys.get(1) != "") implies resolved
  // Recovery reopens only the original complete tuple.
  val recovered = (e.stage == "Reopened") implies
    (resolved and e.choice == e.oldChoice and e.attempt == e.oldAttempt)
  val safety = exclusive and justified and held and recovered
  // Reachable: a retry, an accepted effect, rollback, recovery and Ack.
  val noWitness = not(e.stage == "Reopened" and e.done and
    e.status == "Accepted" and e.attempt == 2)

  // Exercise the harmful completions, including steps after the first
  // safety failure that a shortest counterexample may omit.
  run lateFirstTest = start(true, "").then(choose("Y")).then(issue)
    .then(expire).then(issue).then(arrive(2, "Refused")).then(receive(2))
    .expect(e.status == "Unknown").then(arrive(1, "Accepted"))
    .then(rollback).then(stageEvidence).then(reopen).then(finish)
    .expect(safety and not(noWitness))

  run refusalTest = initFaultRefusal.then(choose("Y")).then(issue)
    .then(expire).then(issue).then(arrive(2, "Refused")).then(receive(2))
    .then(finish).then(arrive(1, "Accepted"))
    .expect(not(justified) and e.status == "Rejected" and e.decisions.get("Y") == "Accepted")

  run staleTest = initFaultStale.then(choose("Y")).then(issue)
    .then(expire).then(issue).then(arrive(1, "Accepted")).then(receive(1))
    .expect(not(justified))

  run branchTest = initFaultBranch.then(choose("Y")).then(issue)
    .then(arrive(1, "Accepted")).then(rollback).then(stageEvidence)
    .then(reopen).then(choose("Z")).then(issue).then(arrive(2, "Accepted"))
    .expect(not(exclusive) and e.decisions.get("Y") == "Accepted" and e.decisions.get("Z") == "Accepted")

  run skipTest = initFaultSkip.then(issue).then(finish).then(arrive(1, "Accepted"))
    .expect(not(held))
}
