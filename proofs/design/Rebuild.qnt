// Restore with no surviving public View. One shard,
// one recovery operation, no competing administration. Old credentials
// are revoked. Ordinary work, external reads and issuance are closed.
// The fixed history at cut C has four distinct business keys. A was
// erased. B has a never-acquired Action and C a parked retry, both
// requiring publication. D was intentionally omitted. IDs, effect keys,
// the contract and conversion rules are unchanged in generation 2.
// Eligibility says whether republishing that contract satisfies the wait.
// Independent recovery evidence is trusted when available. No assumption
// that evidence, a valid baseline or a compatible publication will exist.
module Rebuild {
  pure val history = Set("A", "B", "C", "D")
  pure val retained = history.exclude(Set("A"))
  pure val required = retained.exclude(Set("D"))
  pure val amounts = Map("A" -> 8, "B" -> 2, "C" -> 3, "D" -> 4)
  // The oracle folds the erasure-adjusted log, never the candidate.
  pure val expected = required.fold(0, (n, e) => n + amounts.get(e))

  type State = {
    fault: str, eligible: bool, phase: str, dependencies: Set[str],
    scanned: Set[str], rows: Set[str], total: int, receipts: Set[str],
    omissionProved: bool, reconciled: bool,
    // The app DB commits the pointer and operation result together.
    pointer: int, published: bool, observed: bool,
    // Generation 1 is unavailable. Only the Cell can activate the new map.
    owner: int, online: bool, completed: Set[str]
  }
  var s: State

  action start(eligible: bool, f: str): bool = s' = {
    fault: f, eligible: eligible, phase: "isolated", dependencies: Set(),
    scanned: Set(), rows: Set(), total: 0, receipts: Set(),
    omissionProved: false, reconciled: false, pointer: 0, published: false,
    observed: false, owner: 1, online: false, completed: Set()
  }
  action init = any { start(true, ""), start(false, "") }
  // Read raw backup entries without applying the deletion decision.
  action initFaultErase = start(true, "erase")
  // Verify totals and counts without checking the business keys.
  action initFaultKeys = start(true, "keys")
  // Use the candidate's own total as the expected value.
  action initFaultTotal = start(true, "total")
  // Treat baseline data as proof that each dependent event was applied.
  action initFaultReceipt = start(true, "receipt")
  // Silently drop a skipped event without evidence for the exclusion.
  action initFaultOmission = start(true, "omission")
  // Enumerate only recorded waits, losing the never-acquired obligation.
  action initFaultInventory = start(true, "inventory")
  // Assume every old publication condition accepts the replacement.
  action initFaultMeaning = start(false, "meaning")
  // Publish before verifying the delivery history.
  action initFaultDelivery = start(true, "delivery")
  // Treat private staging as proof of app DB publication.
  action initFaultActivation = start(true, "activation")
  // Open ordinary traffic on the pointer update alone.
  action initFaultResume = start(true, "resume")

  action capture = all {
    s.phase == "isolated",
    s' = { ...s, phase: "building",
      dependencies: if (s.fault == "inventory") Set("C") else Set("B", "C") }
  }

  // Construct in an empty private generation. B is a baseline imported
  // from an untrusted candidate. Even a fault-free checker must reject
  // a wrong key, wrong amount or absent event proof. C is replayed.
  action build(e: str, sample: str): bool = all {
    s.phase == "building", not(s.scanned.contains(e)),
    e == "B" or sample == "clean",
    e != "A" or s.fault == "erase",
    s' = { ...s, scanned: s.scanned.union(Set(e)),
      rows: s.rows.union(Set(if (sample == "key") "Q" else e)),
      total: s.total + (if (e == "B") (if (sample == "sum") 9 else 2)
                        else amounts.get(e)),
      receipts: if (sample == "missing") s.receipts else s.receipts.union(Set(e)) }
  }
  action excludeD(proven: bool): bool = all {
    s.phase == "building", not(s.scanned.contains("D")),
    s' = { ...s, scanned: s.scanned.union(Set("D")), omissionProved: proven }
  }
  action verify = all {
    s.phase == "building", s.scanned == retained,
    s.rows.size() == required.size(), s.rows == required or s.fault == "keys",
    s.total == (if (s.fault == "total") s.total else expected),
    s.omissionProved or s.fault == "omission",
    s.dependencies.subseteq(s.receipts) or s.fault == "receipt",
    s' = { ...s, phase: "verified" }
  }
  action reconcile = all {
    s.phase == "verified", not(s.reconciled),
    s' = { ...s, reconciled: true }
  }
  action stage = all {
    s.phase == "verified", s.eligible or s.fault == "meaning",
    s.reconciled or s.fault == "delivery",
    s' = { ...s, phase: "staged" }
  }

  // A crash can separate every pair of commits. Read the durable result
  // of this publication even if the original reply never arrived.
  action publish = all {
    s.phase == "staged", s.pointer == 0,
    s' = { ...s, pointer: 2, published: true }
  }
  action readResult = all {
    s.published, s.pointer == 2,
    s' = { ...s, observed: true }
  }
  action activate = all {
    s.phase == "staged", s.observed or s.fault == "activation",
    s' = { ...s, owner: 2, phase: "active" }
  }
  action reopen = all {
    not(s.online), s.owner == 2 or (s.fault == "resume" and s.pointer == 2),
    s' = { ...s, online: true }
  }
  // A normal Action rechecks pointer and receipt in one app snapshot.
  action complete(e: str): bool = all {
    s.online, s.dependencies.contains(e), s.pointer == s.owner,
    s.receipts.contains(e),
    s' = { ...s, completed: s.completed.union(Set(e)) }
  }

  action step = any {
    capture,
    { nondet v = Set("clean", "key", "sum", "missing").oneOf()
      build("B", v) },
    build("A", "clean"), build("C", "clean"), excludeD(true), excludeD(false),
    verify, reconcile, stage, publish, readResult, activate, reopen,
    complete("B"), complete("C"), s' = s
  }

  // No generation may recreate A. A private candidate may fail checks,
  // but only exact post-deletion results and evidence may be published.
  val erased = not(s.rows.contains("A")) and not(s.receipts.contains("A"))
  val correctPublication = s.pointer == 2 implies and {
    s.published, s.reconciled, s.eligible, s.omissionProved,
    s.rows == Set("B", "C"), s.total == 5, s.receipts == Set("B", "C"),
    s.dependencies == Set("B", "C")
  }
  val ordered = and {
    (s.owner == 2) implies (s.pointer == 2 and s.observed),
    s.online implies (s.owner == 2 and s.reconciled),
    (s.completed.size() > 0) implies s.online
  }
  val safety = erased and correctPublication and ordered
  // Both Actions finish without a single read or grant on generation 1.
  val noWitness = s.completed != Set("B", "C")

  run noOldViewTest = start(true, "").then(capture).then(build("C", "clean"))
    .then(excludeD(true)).then(build("B", "clean")).then(verify)
    .then(reconcile).then(stage).then(publish)
    .expect(safety and not(s.online) and s.owner == 1 and s.pointer == 2)
    .then(readResult).then(activate).then(reopen).then(complete("B"))
    .then(complete("C")).expect(safety and not(noWitness))
  run missingReceiptTest = initFaultReceipt.then(capture).then(build("B", "missing"))
    .then(build("C", "clean")).then(excludeD(true)).then(verify)
    .then(reconcile).then(stage).then(publish)
    .expect(not(safety) and s.total == expected and not(s.receipts.contains("B")))
}
