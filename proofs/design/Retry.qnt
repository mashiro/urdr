// One source, stream type and operation, a fixed
// second target and one explicit command ID. The first call committed and
// its response was lost. A single restore may retain or remove the result.
// The caller keeps an independent retry record across restarts. A fresh
// request is genuinely new, not an old call whose record was lost. The
// server cannot detect a caller falsely claiming the latter is new.
// Authorization and rule availability are inputs. Physical recovery,
// deletion, token encoding, and the actual ID generator are abstracted.
module Retry {
  type Request = { epoch: int, rule: int, id: str, auto: bool }
  type State = {
    fault: str, client: Request, epoch: int, deployment: str,
    // For this fixed source, type and ID, index by first target only.
    // Zero denotes absence. Other values are the recorded initial epoch.
    results: str -> int, reply: str, disclosed: int, token: int,
    // Independent history and checks at the time of the response.
    retained: bool, executions: int, freshWrites: int, correct: bool
  }
  var s: State
  pure val original = { epoch: 1, rule: 1, id: "once", auto: false }
  // The same input selects a different field under v2. WithNewID also
  // changes its mapping of the explicit command ID when the rule changes.
  pure def target(q) = {
    val targets = Map(1 -> "A", 2 -> "B")
    val generated = Map(1 -> Map("once" -> "A"), 2 -> Map("once" -> "B"))
    if (q.auto) generated.get(q.rule).get(q.id) else targets.get(q.rule)
  }

  action start(f) = s' = {
    fault: f, client: original, epoch: 1, deployment: "v1",
    results: Map("A" -> 0, "B" -> 0), reply: "idle", disclosed: 0, token: 0,
    retained: false, executions: 0, freshWrites: 0, correct: true
  }
  action init = start("ok")
  // Retag an old retry with the current epoch after a lookup miss.
  action initFaultRetag = start("retag")
  // An epoch-qualified result key hides a retained decision from new calls.
  action initFaultKey = start("key")
  // Reinterpret an old field selection when v1 is unavailable.
  action initFaultRule = start("rule")
  // Use the latest generator when the request has a blank target.
  action initFaultAuto = start("auto")
  // Let old result lookups bypass authorization or semantic comparison.
  action initFaultAuth = start("auth")
  action initFaultInput = start("input")
  // Replay a current result to an older caller with the same request ID.
  action initFaultCollision = start("collision")
  // Issue a fresh token for a decision from the restored history.
  action initFaultToken = start("token")

  action firstCall(auto) = {
    val q = original.with("auto", auto)
    all {
      s.executions == 0,
      s' = { ...s, client: q, results: s.results.set(target(q), q.epoch),
             retained: true, executions: 1, reply: "lost" }
    }
  }
  // A new deployment may retain a compatible resolver for the old rule.
  action deploy(kind) = all {
    s.executions == 1, s.deployment == "v1", s' = { ...s, deployment: kind, reply: "idle", disclosed: 0, token: 0 }
  }
  action restore(keep) = all {
    s.executions == 1, s.epoch == 1,
    s' = { ...s, epoch: 2, retained: keep,
           results: if (keep) s.results else s.results.set("A", 0),
           reply: "idle", disclosed: 0, token: 0 }
  }

  // Independently specify answers from the backup and command history.
  // A dropped old result is Unknown, not a refusal or permission to run.
  // A different initial epoch forces reconciliation in either direction.
  def expected(call) =
    if (call == "denied") "Denied"
    else if (s.deployment == "v2") "Incompatible"
    else if (call == "fresh")
      (if (s.retained) "Reconcile" else if (s.freshWrites == 0) "Commit" else "Replay")
    else if (s.freshWrites > 0) "Reconcile"
    else if (not(s.retained)) "Unknown"
    else if (call == "changed") "Mismatch"
    else "Replay"

  action request(call) = {
    val fresh = call == "fresh"
    val retry = call == "retry"
    val retag = retry and s.fault == "retag" and s.results.get(target(s.client)) == 0
    val q = if (fresh or retag) s.client.with("epoch", s.epoch) else s.client
    val compatible = s.deployment != "v2"
    val fallback = retry and not(q.auto) and not(compatible) and s.fault == "rule"
    val regenerate = retry and q.auto and s.deployment == "dual" and s.fault == "auto"
    val first = target(if (fallback or regenerate) q.with("rule", 2) else q)
    val previous = s.results.get(first)
    val stored = if (fresh and s.fault == "key" and previous != q.epoch) 0 else previous
    val old = q.epoch != s.epoch
    val authorized = call != "denied" or (old and stored != 0 and s.fault == "auth")
    val matches = call != "changed" or (old and s.fault == "input")
    val answer =
      if (not(authorized)) "Denied"
      else if (not(compatible or fallback)) "Incompatible"
      else if (stored == 0) (if (old) "Unknown" else "Commit")
      else if (stored != q.epoch and not(retry and old and s.fault == "collision")) "Reconcile"
      else if (not(matches)) "Mismatch"
      else "Replay"
    val writes = answer == "Commit"
    val sent = if (writes) s.epoch else if (answer == "Replay") stored else 0
    val token = if (sent == 0 or (old and s.fault != "token")) 0 else s.epoch
    val wanted = expected(call)
    val decision = if (wanted.in(Set("Commit", "Replay"))) (if (fresh) 2 else 1) else 0
    all {
      s.executions > 0,
      // A genuinely new colliding call under rule 1 addresses the same A.
      // Other new target choices are covered by Command.
      not(fresh) or (s.epoch == 2 and s.deployment == "v1"),
      s' = { ...s, reply: answer, disclosed: sent, token: token,
        results: if (writes) s.results.set(first, s.epoch) else s.results,
        executions: if (writes and not(fresh)) s.executions + 1 else s.executions,
        freshWrites: if (writes and fresh) s.freshWrites + 1 else s.freshWrites,
        correct: and {
          answer == wanted, sent == decision,
          token == (if (decision == s.epoch) decision else 0)
        }
      }
    }
  }
  action step = any {
    firstCall(true), firstCall(false), restore(true), restore(false),
    deploy("dual"), deploy("v2"),
    { nondet call = Set("retry", "fresh", "changed", "denied").oneOf()
      request(call) },
    s' = s
  }

  // A retry can never execute again, even if the original result vanishes.
  // The new request can commit only into a genuinely vacant slot.
  val safety = and {
    s.correct, s.executions <= 1, s.results.get("B") == 0,
    s.freshWrites <= 1, s.retained implies s.freshWrites == 0,
    s.results.get("A") == (if (s.retained) 1 else if (s.freshWrites == 1) 2 else 0)
  }
  val noWitness = not(s.client.auto and s.deployment == "dual" and s.epoch == 2
    and s.reply == "Replay" and s.disclosed == 1 and s.token == 0)

  run retainedTest = init.then(firstCall(true)).then(restore(true))
    .then(request("fresh")).expect(s.reply == "Reconcile" and s.disclosed == 0)
    .then(deploy("dual")).then(request("denied")).expect(s.reply == "Denied" and s.disclosed == 0)
    .then(request("retry")).expect(safety and not(noWitness))
  run missingTest = init.then(firstCall(false)).then(restore(false)).then(request("retry"))
    .expect(s.reply == "Unknown" and s.executions == 1)
    .then(request("fresh")).expect(s.reply == "Commit" and s.disclosed == 2)
    .then(request("retry")).expect(safety and s.reply == "Reconcile" and s.disclosed == 0)
  run incompatibleTest = init.then(firstCall(false)).then(deploy("v2"))
    .then(request("retry")).expect(safety and s.reply == "Incompatible")
}
