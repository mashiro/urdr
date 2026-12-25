// One event, one stable processing ID,
// effect Y = command ID Y. A two-stream call starts with A and C. A Split
// can change the worker, not the original destination contract. The new
// worker may also run a changed targeting rule. Remote decisions are
// indexed by source and first stream (type and command ID are fixed).
//
// One lost response, one handoff, one automatic retry and deletion of C.
// A packet can arrive in the same step it is sent. Only the receiver
// commits in that step. The sender separately learns the decision.
// Assume authorized requests at the proposed destination, atomic
// destination decisions and permanent ID retention. Namespace changes
// can be valid for the new caller but incompatible with Y. Epoch changes
// represent requests with a different initial epoch, not a database
// restore. Effects covers delayed communication and sender rollback.
module Remote {
  // Symbols stand for exact equality tests. body includes the operation,
  // semantic input and expected versions. No raw payload in the proof.
  type Contract = { src: str, epoch: int, first: str, second: str, scope: str, body: int }
  type Proof = { identity: Contract, decision: str }
  pure val original = { src: "S", epoch: 1, first: "A", second: "C", scope: "N", body: 1 }
  pure val rerouted = original.with("first", "B")
  pure val proposals = Set(original, rerouted, original.with("epoch", 2),
    original.with("scope", "M"), original.with("body", 2),
    original.with("second", "D"), original.with("src", "T"))
  pure val missing = { identity: original, decision: "None" }
  pure val firstKeys = Set("A", "B", "T.A")
  // The only alternate source in proposals has first stream A.
  pure def key(q: Contract): str = if (q.src == "T") "T.A" else q.first

  type State = {
    fault: str, phase: str, candidate: Contract, canUseOriginal: bool,
    proofs: str -> Proof, deleted: bool, ordinary: bool,
    retry: str, learned: str, via: str,
    // History monitors. Never authorize a write from these observations.
    initial: str, accepts: int, replayAfterDelete: bool,
    executeAfterDelete: bool, invalidLookup: bool
  }
  var r: State

  action start(f: str): bool = r' = {
    fault: f, phase: "InFlight", candidate: original, canUseOriginal: true,
    proofs: firstKeys.mapBy(_ => missing), deleted: false, ordinary: false,
    retry: "None", learned: "None", via: "None",
    initial: "None", accepts: 0, replayAfterDelete: false,
    executeAfterDelete: false, invalidLookup: false
  }
  action init = start("")
  // Allow a Split that cannot preserve an unresolved destination contract.
  action initFaultSplit = start("split")
  // Weaken just one sender comparison on the automatic retry.
  action initFaultFirst = start("first")
  action initFaultEpoch = start("epoch")
  action initFaultNamespace = start("scope")
  action initFaultSource = start("source")
  // Ignore C's deletion and use the proof to reconstruct an ordinary reply.
  action initFaultReplay = start("replay")
  // Treat erasure of the response as absence of a previous command.
  action initFaultExecute = start("execute")
  // Erase the separate proof together with the ordinary result.
  action initFaultForget = start("forget")
  // Match a dedicated query by the command key alone.
  action initFaultLookup = start("lookup")
  // Omit the separate permission check on the dedicated query.
  action initFaultPermission = start("permission")

  // The receiver writes a restricted proof in the same transaction as
  // the decision. The source has not yet received that decision.
  action decide(result: str): bool = all {
    r.phase == "InFlight",
    r' = { ...r, phase: "InTransit", ordinary: true, initial: result,
      proofs: r.proofs.set(key(original), { identity: original, decision: result }),
      accepts: if (result == "Accepted") 1 else 0 }
  }
  action lose = all {
    r.phase == "InTransit",
    r' = r.with("phase", "Unknown")
  }

  // Split transfers the obligation only if the new worker can use the
  // original contract. The live rule may still change after activation.
  action split(compatible: bool): bool = all {
    r.phase == "Unknown", compatible or r.fault == "split",
    r' = { ...r, phase: "Moved", canUseOriginal: compatible }
  }
  action revise(q: Contract): bool = all {
    r.phase == "Moved",
    r' = { ...r, phase: "Routed", candidate: q }
  }

  // Compare with the original effect contract before issuing any I/O.
  def compatible(q: Contract): bool = and {
    q.first == original.first or r.fault == "first",
    q.src == original.src or r.fault == "source",
    q.epoch == original.epoch or r.fault == "epoch",
    q.scope == original.scope or r.fault == "scope",
    q.second == original.second, q.body == original.body
  }

  // Each proposed rule is internally consistent at its destination.
  // A retry targeting B therefore misses A's result even though both use
  // command ID Y. A different epoch is NOT a new command key.
  action retry = {
    val q = r.candidate
    val prior = r.proofs.get(key(q))
    val gone = r.deleted and q.second == "C"
    val execute = (prior == missing and not(gone)) or (gone and r.fault == "execute")
    val replay = prior != missing and prior.identity == q and
      (r.ordinary or (gone and r.fault == "replay"))
    val response = if (execute) "Accepted" else if (replay) prior.decision else "Blocked"
    all {
      r.phase == "Routed", compatible(q),
      r' = { ...r, phase: "Retried", retry: response,
        proofs: if (execute) r.proofs.set(key(q), { identity: q, decision: "Accepted" })
          else r.proofs,
        accepts: if (execute) r.accepts + 1 else r.accepts,
        replayAfterDelete: gone and replay, executeAfterDelete: gone and execute }
    }
  }
  action receive = all {
    r.phase == "Retried", r.retry != "Blocked",
    r' = { ...r, phase: "Resolved", learned: r.retry, via: "Ordinary" }
  }

  // C is the SECOND target. Deletion removes ordinary result access for
  // the command keyed under A. An already emitted reply is not recalled.
  action eraseSecond = all {
    r.phase != "InFlight", not(r.deleted),
    r' = { ...r, deleted: true, ordinary: false,
      proofs: if (r.fault == "forget") r.proofs.set(key(original), missing) else r.proofs }
  }

  // A separate authorized lookup is allowed after deletion. It returns
  // only the binding decision, never a response body or application data.
  action consult(q: Contract, permitted: bool): bool = {
    val proof = r.proofs.get(key(q))
    all {
      r.phase == "Routed" or r.phase == "Retried",
      proof != missing, permitted or r.fault == "permission",
      proof.identity == q or r.fault == "lookup",
      r' = { ...r, phase: "Resolved", learned: proof.decision, via: "Proof",
        invalidLookup: not(permitted) or q != original }
    }
  }

  action step = any {
    decide("Accepted"), decide("Rejected"), lose,
    split(true), split(false), retry, receive, eraseSecond,
    { nondet q = proposals.oneOf()
      any { revise(q), consult(q, true), consult(q, false) } },
    r' = r
  }

  // One effect stays on one contract despite Split and changing rules.
  // Count business acceptances across ALL first targets and sources.
  val pinned = r.canUseOriginal and (r.retry == "None" or r.candidate == original)
  val once = r.accepts <= 1
  // A tombstone forbids both executing anew and reconstructing a reply.
  val erased = not(r.replayAfterDelete) and not(r.executeAfterDelete) and
    (r.deleted implies not(r.ordinary))
  // Erasing C must not erase the evidence under A. No result from an
  // unauthorized query or from a different invocation may be adopted.
  val evidence = and {
    r.proofs.get(key(original)) == { identity: original, decision: r.initial },
    not(r.invalidLookup), r.learned == "None" or r.learned == r.initial
  }
  val safety = pinned and once and erased and evidence

  // Reachable: an ordinary retry fails after C is erased, yet the new
  // worker can reconcile A's accepted decision without replaying a body.
  val noWitness = not(r.deleted and r.retry == "Blocked" and
    r.via == "Proof" and r.learned == "Accepted")

  // This checks the concrete loss even if a shorter failure also exists.
  run changedTargetTest = initFaultFirst.then(decide("Accepted")).then(lose)
    .then(split(true)).then(revise(rerouted)).then(retry)
    .expect(not(once) and r.accepts == 2 and
      r.proofs.get("A").decision == "Accepted" and r.proofs.get("B").decision == "Accepted")

  run reconcileTest = init.then(decide("Accepted")).then(lose).then(split(true))
    .then(revise(original)).then(eraseSecond).then(retry)
    .then(consult(original, true)).expect(safety and not(noWitness))

  run rejectionTest = init.then(decide("Rejected")).then(lose).then(split(true))
    .then(revise(rerouted)).then(eraseSecond).then(consult(original, true))
    .expect(safety and r.learned == "Rejected" and r.retry == "None")
}
