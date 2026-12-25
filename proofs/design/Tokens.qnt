// One source, one shard, sparse positions.
// Each trace selects one token over a fixed stream index. A1's stored X
// upcasts to the target Y. A2 is filtered except under the "two" contract. B1 is Y. Positions
// identify events only within the same history. Each alternative grouping
// represents a different command history ending in this same index.
// The View is observed in one snapshot of a newly published generation.
// Delivery models Passed and parking. Here only the fixed initial range is
// needed. Authentication of endpoints, upgrade compatibility, restoration
// of the View itself and the DB's actual allocator are assumed separately.
module Tokens {
  pure val index = Set(
    { stream: "A", version: 1, pos: 9, kind: "X" },
    { stream: "A", version: 2, pos: 16, kind: "Z" },
    { stream: "B", version: 1, pos: 37, kind: "Y" })
  pure val tokens = Set("A", "A2", "B", "pair", "two", "trim", "empty")
  pure val starts = Set("begin", "tail", "copy", "base", "verified")
  pure val oldReceipts = Map(9 -> "receipt", 16 -> "receipt", 37 -> "receipt")

  type State = {
    fault: str, token: str, scope: str, proof: int -> str,
    epoch: str, position: int, prior: int, matchedOld: bool
  }
  var s: State

  action start(f) = s' = {
    fault: f, token: "empty", scope: "idle",
    proof: Map(9 -> "pending", 16 -> "pending", 37 -> "pending"),
    epoch: "original", position: 0, prior: 0, matchedOld: false
  }
  action init = start("none")
  // Use only the last version of A, losing A1 from its interval.
  action initFaultTail = start("tail")
  // Classify events by stored kind without the View's pinned upcast.
  action initFaultUpcast = start("upcast")
  // Read the former generation's receipts instead of the published one.
  action initFaultGeneration = start("generation")
  // Treat a baseline aggregate as covering the history before its cut.
  action initFaultBase = start("base")
  // Let a token for two streams omit its B interval.
  action initFaultTrim = start("trim")
  // Trust a token issued before a restore.
  action initFaultEpoch = start("epoch")
  // Accept the retained tail itself as the first new position.
  action initFaultPosition = start("position")
  // Match receipts by source, shard and position, omitting recording epoch.
  action initFaultReceipt = start("receipt")

  // Check just the last targeted receipt per stream.
  action initFaultLast = start("last")

  action open(t, startAt) = all {
    s.scope == "idle",
    // Tail cannot bisect the pair, a single atomic commit.
    not(startAt == "tail" and t == "pair"),
    s' = { ...s, token: t, scope: startAt,
      proof: if (startAt == "verified") Map(9 -> "receipt", 16 -> "receipt", 37 -> "receipt")
             else s.proof }
  }

  // Tail at 16 excludes 16. A baseline at 37 has no individual coverage
  // unless separately certified. FromReactor copies P=37 and the A1
  // exception, preserving A1..A2 in scope even after the parked work ends.
  def covers(e) =
    if (s.scope == "tail") e.pos > 16
    else if (s.scope == "base") e.pos > 37 or s.fault == "base"
    else if (s.scope == "copy") e.pos > 37 or (e.stream == "A" and e.version >= 1)
    else true

  action record(k, result) = all {
    s.scope != "idle", s.epoch == "original", s.proof.get(k) == "pending",
    index.exists(e => e.pos == k and (e.kind != "Z" or s.token == "two") and covers(e)),
    k != 16 or s.proof.get(9) != "pending",
    s' = { ...s, proof: s.proof.set(k, result) }
  }
  // A passed event loses its proof and no delivery remains to create it.
  action loseEvidence(k) = all {
    s.epoch == "original", s.proof.get(k) == "receipt",
    s' = { ...s, proof: s.proof.set(k, "lost") }
  }

  // Two restores from exactly the same backup. All old events keep their
  // original IDs. The next append may reuse a discarded position from a
  // different epoch, but never any position in the retained prefix.
  action restore = all {
    s.scope == "begin", s.token == "pair",
    s.epoch == "original" or (s.epoch == "one" and s.position > 0),
    s' = { ...s, epoch: if (s.epoch == "original") "one" else "two",
      prior: s.position, position: 0, matchedOld: false }
  }
  action appendNew(p) = all {
    s.epoch != "original", s.position == 0,
    p > 37 or s.fault == "position",
    s' = { ...s, position: p,
      matchedOld: s.prior == p and (s.fault == "receipt" or s.epoch == "one") }
  }
  action step = any {
    { nondet t = tokens.oneOf()
      nondet startAt = starts.oneOf()
      open(t, startAt) },
    { nondet k = Set(9, 16, 37).oneOf()
      nondet result = Set("receipt", "omitted").oneOf()
      record(k, result) },
    { nondet k = Set(9, 16, 37).oneOf()
      loseEvidence(k) },
    restore,
    { nondet p = Set(37, 48).oneOf()
      appendNew(p) },
    s' = s
  }

  // Decode each block against the stream index, never infer counts by
  // subtracting positions. "trim" presents only the A block of "pair".
  val fromA = if (s.token == "A2" or s.fault == "tail") 2 else 1
  val throughA = if (s.token.in(Set("B", "empty"))) 0 else 2
  val interval = index.filter(e => if (e.stream == "A")
    fromA <= e.version and e.version <= throughA else s.token.in(Set("B", "pair")))
  pure def upcast(kind) = if (kind == "X") "Y" else kind
  val required = interval.filter(e =>
    (if (s.fault == "upcast") e.kind else upcast(e.kind)) == "Y" or
      (s.token == "two" and e.kind == "Z"))
  val receipts = if (s.fault == "generation") oldReceipts else s.proof
  def proofAt(position) = receipts.get(
    if (s.fault == "last" and position == 9 and s.token == "two") 16 else position)
  val answer =
    if (s.epoch != "original" and s.fault != "epoch") "Invalid"
    else if (s.token == "trim" and s.fault != "trim") "Invalid"
    else if (interval.size() == 0) "NoWrites"
    else if (not(interval.forall(e => covers(e)))) "OutOfRange"
    else if (required.size() == 0) "NoTargets"
    else if (required.exists(e => proofAt(e.pos) == "lost")) "Fault"
    else if (required.exists(e => proofAt(e.pos) == "omitted")) "Omitted"
    else if (required.forall(e => proofAt(e.pos) == "receipt")) "Applied"
    else "Waiting"

  // Independent truth table over event and token names. A success must
  // cover every applicable event, while an excluded member invalidates
  // the whole range. A2 alone is never evidence. If several non-success
  // reasons apply, this fixture gives lost evidence precedence over omission.
  val needsA = s.token.in(Set("A", "pair", "two"))
  val needsB = s.token.in(Set("B", "pair"))
  val outside = (s.scope == "copy" and needsB) or
    (s.scope == "tail" and s.token != "B") or s.scope == "base"
  def hasStatus(status) = (needsA and s.proof.get(9) == status) or
    (s.token == "two" and s.proof.get(16) == status) or
    (needsB and s.proof.get(37) == status)
  val expected =
    if (s.epoch != "original" or s.token == "trim") "Invalid"
    else if (s.token == "empty") "NoWrites"
    else if (outside) "OutOfRange"
    else if (s.token == "A2") "NoTargets"
    else if (hasStatus("lost")) "Fault"
    else if (hasStatus("omitted")) "Omitted"
    else if (hasStatus("pending")) "Waiting"
    else "Applied"

  val safety = and {
    answer == expected, s.position == 0 or s.position > 37, not(s.matchedOld)
  }
  run lastOnlyTest = init.then(open("two", "begin"))
    .then(record(9, "omitted")).then(record(16, "receipt"))
    .expect(answer == "Omitted" and safety)

  // A certified baseline covers both intervals of an earlier token
  // and includes proof for both target events in the published generation.
  val noWitness = not(s.scope == "verified" and s.token == "pair" and answer == "Applied")
}
