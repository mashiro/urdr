// Two shards A and B. At initialization a writer
// has read the old, open contract and a saved rejection is visible to a
// Gateway hint. The hint can outlive an intervening transaction. Fresh
// validation and observability of the result are one linearization point.
// The valid path assumes serializable conflict reads or equivalent locks.
// This abstracts retry backoff, clock bounds, encoding, handler readiness,
// physical restore, and the actual DB implementation of those conflicts.
module Gate {
  var fault: str
  // Only B's event type is changing. Contract 0 has no required handler.
  // A close, capture and restart cannot overwrite the audit stop bits.
  var phase: str
  var audit: bool
  var halted: str -> bool
  // One additional invalidation of the hinted history per execution.
  var change: str

  // One two-target writer per contract. The log here projects onto the
  // affected type. No other event contributes to this cut.
  var oldKind: str
  var newWrite: bool
  var cut: int
  var mixedWrite: str
  // Ghost checks at the linearization point, not when a response arrives.
  var writeOK: bool
  var replyOK: bool

  // One additional worker on A. Its lease does not expire or rotate during
  // the audit. B's type cutover leaves this unrelated lane untouched.
  // Each trace projects onto the first attempted worker mutation after
  // grant acquisition. No model of the external effect itself is needed.
  pure val lease = { epoch: 1, fence: 7, grant: 19 }
  val currentLease = lease.with("epoch", if (change == "restore") 2 else 1)
  var worker: str
  var frozenWorker: str

  pure val shards = Set("A", "B")
  pure val changes = Set("eraseA", "eraseB", "restore", "expire", "replace")
  action start(f) = all {
    fault' = f, phase' = "open", audit' = false,
    halted' = shards.mapBy(_ => false), change' = "none",
    worker' = "idle", frozenWorker' = "unset",
    oldKind' = "none", newWrite' = false, cut' = -1, mixedWrite' = "none",
    writeOK' = true, replyOK' = true
  }
  action init = start("none")
  // Use B's initial open bit without a conflicting read during closure.
  action initFaultSnapshot = start("snapshot")
  // Compare only the open bit after reopening, ignoring the contract version.
  action initFaultContract = start("contract")
  // Let a hinted writer miss the atomic Cell-wide audit stop.
  action initFaultAudit = start("audit")
  // On a read-only retry, trust a hinted result after a second-target erasure.
  action initFaultReplay = start("replay")
  // Treat an unrelated successful write as validation of the replay in a packet.
  action initFaultMixed = start("mixed")

  // Check only the stored kind X, bypassing the closure of required Y.
  action initFaultUpcast = start("upcast")
  // Omit the conflicting stop read on exactly one storage path at a time.
  action initFaultGrant = start("grant")
  action initFaultAck = start("ack")
  action initFaultStep = start("step")
  action initFaultEffect = start("effect")
  action initFaultTimer = start("timer")

  action keepWorker = all { worker' = worker, frozenWorker' = frozenWorker }
  action keepLog = all {
    oldKind' = oldKind, newWrite' = newWrite, mixedWrite' = mixedWrite,
    writeOK' = writeOK, replyOK' = replyOK
  }
  action keepControl = all {
    phase' = phase, cut' = cut, audit' = audit, halted' = halted, change' = change
  }
  action stop = all {
    not(audit), fault' = fault, audit' = true, halted' = shards.mapBy(_ => true),
    phase' = phase, cut' = cut, change' = change, keepLog,
    worker' = worker, frozenWorker' = worker
  }
  action invalidate(c) = all {
    change == "none", change' = c, fault' = fault, audit' = audit, halted' = halted,
    phase' = phase, cut' = cut, keepLog, keepWorker
  }
  // Record a grant or a single durable Ack, Step, effect reservation or
  // timer mutation. A stopped shard refuses the transaction without changing
  // worker state, even when the entire lease still matches.
  action acquire = all {
    worker == "idle", change != "restore", change != "eraseA",
    keepControl, keepLog, fault' = fault, frozenWorker' = frozenWorker,
    worker' = if (not(halted.get("A")) or fault == "grant") "held" else worker
  }
  action perform(op) = all {
    worker == "held", lease == currentLease, change != "eraseA",
    keepControl, keepLog, fault' = fault, frozenWorker' = frozenWorker,
    worker' = if (not(halted.get("A")) or fault == op) op else worker
  }

  val oldTail = if (oldKind != "none") 1 else 0
  action deploy = all {
    phase != "new", fault' = fault, audit' = audit, halted' = halted, change' = change,
    phase' = if (phase == "open") "closed" else if (phase == "closed") "captured" else "new",
    cut' = if (phase == "closed") oldTail else cut,
    keepLog, keepWorker
  }

  // The old attempt may be serialized before closure or conflict. A new
  // writer requires a fresh read of the installed definition after activation.
  // Both X and Y can reach required Y. The registered set of reachable
  // kinds, including upcasts, determines whether B's closure applies.
  action publish(old, stored) = {
    val kinds = if (stored == "X" and fault != "upcast") Set("X", "Y") else Set(stored)
    val affected = "Y".in(kinds)
    val open = phase == "open" or phase == "new"
    val live = not(halted.get("A")) and not(halted.get("B"))
    all {
      if (old) oldKind == "none" else not(newWrite) and phase == "new",
      live or (old and fault == "audit"),
      not(affected) or open or (old and fault == "snapshot"),
      not(old) or phase != "new" or fault == "contract",
      change != "restore", change != "eraseA", change != "eraseB",
      keepControl, keepWorker, fault' = fault, mixedWrite' = mixedWrite, replyOK' = replyOK,
      oldKind' = if (old) stored else oldKind, newWrite' = (newWrite or not(old)),
      writeOK' = and {
        not(audit), if (old) phase == "open" else phase == "new",
        not(change.in(Set("restore", "eraseA", "eraseB")))
      }
    }
  }

  // "all" is a packet of saved B outcomes, "pair" a separate A->B result,
  // "mixed" a B replay alongside an independent fresh A write. No two-
  // stream command is placed in a packet. Splitting a packet can leave just
  // the replay. A successful write to A cannot validate a stale read of B.
  action retry(path) = {
    val pair = path == "pair"
    val mixed = path == "mixed"
    val currentA = not(halted.get("A")) and change != "eraseA" and change != "restore"
    val currentB = not(halted.get("B")) and change != "eraseB" and change != "restore"
    val matches = change != "replace" and change != "expire"
    val fresh = currentB and (not(pair) or currentA) and matches
    val useHint = (fault == "replay" and pair and currentA and matches)
      or (fault == "mixed" and mixed)
    val returned = useHint or fresh
    all {
      not(mixed) or (mixedWrite == "none" and currentA),
      keepControl, keepWorker, fault' = fault, oldKind' = oldKind, newWrite' = newWrite,
      mixedWrite' = if (mixed) (if (change == "eraseB") "afterErase" else "written") else mixedWrite,
      writeOK' = (not(mixed) or (not(audit) and not(change.in(Set("restore", "eraseA"))))),
      // A restored epoch, changed input, expired record or erased target
      // prevents ordinary replay. An unrelated deletion of A leaves B usable.
      replyOK' = (returned == (not(audit) and
        (change == "none" or (not(pair) and change == "eraseA"))))
    }
  }

  action step = any {
    stop, deploy,
    { nondet c = changes.oneOf()
      invalidate(c) },
    { nondet stored = Set("X", "Y").oneOf()
      publish(true, stored) },
    publish(false, "Y"),
    acquire,
    { nondet op = Set("ack", "step", "effect", "timer").oneOf()
      perform(op) },
    { nondet path = Set("all", "pair", "mixed").oneOf()
      retry(path) },
    all { fault' = fault, keepControl, keepLog, keepWorker }
  }

  // The old prefix remains fixed from capture onward. Control replacement
  // cannot clear the stop. Every observed write and replay was permitted.
  val fixedCut = cut == -1 or cut == oldTail
  val stickyStop = shards.forall(s => halted.get(s) == audit)
  // Freeze exactly what was durable when the stop committed. Earlier
  // changes remain valid and a matching grant cannot advance the state.
  val noStoppedMutation = not(audit) or worker == frozenWorker
  val safety = fixedCut and stickyStop and writeOK and replyOK and noStoppedMutation

  run heldAcrossStopTest = init.then(acquire).then(stop)
    .then(perform("ack")).then(perform("step")).then(perform("effect")).then(perform("timer"))
    .expect(lease == currentLease and worker == "held" and safety)
  run stopAfterAckTest = init.then(acquire).then(perform("ack")).then(stop)
    .expect(worker == "ack" and safety)
  run oldFormatTest = init.then(publish(true, "X")).then(deploy).then(deploy)
    .then(deploy).then(publish(false, "Y")).expect(cut == 1 and newWrite and safety)
  run missedClosureTest = initFaultUpcast.then(deploy).then(publish(true, "X"))
    .expect(oldKind == "X" and not(safety))

  // A legitimate old write is in the cut, a new one follows it, and an
  // independent A write succeeds despite deletion of B and a stale B hint.
  val noWitness = not(cut == 1 and newWrite and mixedWrite == "afterErase")
}
