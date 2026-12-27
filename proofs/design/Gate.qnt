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
  var phase: str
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

  pure val changes = Set("eraseA", "eraseB", "restore", "expire", "replace")
  action start(f) = all {
    fault' = f, phase' = "open", change' = "none",
    oldKind' = "none", newWrite' = false, cut' = -1, mixedWrite' = "none",
    writeOK' = true, replyOK' = true
  }
  action init = start("none")
  // Use B's initial open bit without a conflicting read during closure.
  action initFaultSnapshot = start("snapshot")
  // Compare only the open bit after reopening, ignoring the contract version.
  action initFaultContract = start("contract")
  // On a read-only retry, trust a hinted result after a second-target erasure.
  action initFaultReplay = start("replay")
  // Treat an unrelated successful write as validation of the replay in a packet.
  action initFaultMixed = start("mixed")

  // Check only the stored kind X, bypassing the closure of required Y.
  action initFaultUpcast = start("upcast")
  action keepLog = all {
    oldKind' = oldKind, newWrite' = newWrite, mixedWrite' = mixedWrite,
    writeOK' = writeOK, replyOK' = replyOK
  }
  action keepControl = all {
    phase' = phase, cut' = cut, change' = change
  }
  action invalidate(c) = all {
    change == "none", change' = c, fault' = fault,
    phase' = phase, cut' = cut, keepLog
  }
  val oldTail = if (oldKind != "none") 1 else 0
  action deploy = all {
    phase != "new", fault' = fault, change' = change,
    phase' = if (phase == "open") "closed" else if (phase == "closed") "captured" else "new",
    cut' = if (phase == "closed") oldTail else cut,
    keepLog
  }

  // The old attempt may be serialized before closure or conflict. A new
  // writer requires a fresh read of the installed definition after activation.
  // Both X and Y can reach required Y. The registered set of reachable
  // kinds, including upcasts, determines whether B's closure applies.
  action publish(old, stored) = {
    val kinds = if (stored == "X" and fault != "upcast") Set("X", "Y") else Set(stored)
    val affected = "Y".in(kinds)
    val open = phase == "open" or phase == "new"
    all {
      if (old) oldKind == "none" else not(newWrite) and phase == "new",
      not(affected) or open or (old and fault == "snapshot"),
      not(old) or phase != "new" or fault == "contract",
      change != "restore", change != "eraseA", change != "eraseB",
      keepControl, fault' = fault, mixedWrite' = mixedWrite, replyOK' = replyOK,
      oldKind' = if (old) stored else oldKind, newWrite' = (newWrite or not(old)),
      writeOK' = and {
        if (old) phase == "open" else phase == "new",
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
    val currentA = change != "eraseA" and change != "restore"
    val currentB = change != "eraseB" and change != "restore"
    val matches = change != "replace" and change != "expire"
    val fresh = currentB and (not(pair) or currentA) and matches
    val useHint = (fault == "replay" and pair and currentA and matches)
      or (fault == "mixed" and mixed)
    val returned = useHint or fresh
    all {
      not(mixed) or (mixedWrite == "none" and currentA),
      keepControl, fault' = fault, oldKind' = oldKind, newWrite' = newWrite,
      mixedWrite' = if (mixed) (if (change == "eraseB") "afterErase" else "written") else mixedWrite,
      writeOK' = (not(mixed) or not(change.in(Set("restore", "eraseA")))),
      // A restored epoch, changed input, expired record or erased target
      // prevents ordinary replay. An unrelated deletion of A leaves B usable.
      replyOK' = (returned ==
        (change == "none" or (not(pair) and change == "eraseA")))
    }
  }

  action step = any {
    deploy,
    { nondet c = changes.oneOf()
      invalidate(c) },
    { nondet stored = Set("X", "Y").oneOf()
      publish(true, stored) },
    publish(false, "Y"),
    { nondet path = Set("all", "pair", "mixed").oneOf()
      retry(path) },
    all { fault' = fault, keepControl, keepLog }
  }

  // The old prefix remains fixed from capture onward. Every observed write and
  // replay was permitted.
  val fixedCut = cut == -1 or cut == oldTail
  val safety = fixedCut and writeOK and replyOK

  run oldFormatTest = init.then(publish(true, "X")).then(deploy).then(deploy)
    .then(deploy).then(publish(false, "Y")).expect(cut == 1 and newWrite and safety)
  run missedClosureTest = initFaultUpcast.then(deploy).then(publish(true, "X"))
    .expect(oldKind == "X" and not(safety))

  // A legitimate old write is in the cut, a new one follows it, and an
  // independent A write succeeds despite deletion of B and a stale B hint.
  val noWitness = not(cut == 1 and newWrite and mixedWrite == "afterErase")
}
