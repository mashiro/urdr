// A caller sends one prepared request, also after it was answered. Replies
// get lost, the server's target rules change, a restore drops or keeps the
// outcome, and a new request in the restored database has the same command ID.
module Resend {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  // What a target recorded under the command ID. Epoch 0 stands for nothing.
  type Outcome = { epoch: int, kind: str, own: bool }
  type State = {
    epoch: int,
    // The epoch that the server's process last read.
    known: int,
    rule: int,
    results: str -> Outcome,
    // The epoch and rules in the prepared request.
    first: { epoch: int, rule: int },
    // What the server does with the request, and what the caller knows.
    pc: str,
    reply: str,
    // Another stream holds the value that an acceptance claims.
    claimed: bool,
    // Every decision of the caller's request, also those a restore dropped.
    history: List[{ target: str, kind: str }]
  }
  var s: State

  pure val none = { epoch: 0, kind: "", own: false }
  pure def target(rule) = if (rule == 1) "B" else "C"

  action init = {
    nondet claimed = Set(true, false).oneOf()
    s' = {
      epoch: 1, known: 1, rule: 1, results: Map("B" -> none, "C" -> none),
      first: { epoch: 1, rule: 1 }, pc: "idle", reply: "none", claimed: claimed, history: []
    }
  }

  // The server's rules pick the stream. They are those of the request, or the
  // request is refused.
  val stream = target(s.rule)
  val saved = s.results.get(stream)

  // An outcome of another epoch than the request's first one is not its own.
  val found =
    if (saved.epoch == 0) "miss"
    else if (saved.epoch == s.first.epoch or fault == "adopt") saved.kind
    else "other"

  action receive = all {
    s.pc == "idle",
    // The process reads the epoch again when the request names another one.
    val known = if (s.first.epoch != s.known) s.epoch else s.known
    if (s.first.rule != s.rule and fault != "rule")
      s' = { ...s, reply: "incompatible" }
    else if (found != "miss")
      s' = { ...s, known: known, reply: found }
    else if (s.first.epoch != known and fault != "retag")
      s' = { ...s, known: known, reply: "unknown" }
    else
      s' = { ...s, known: known, pc: "decide" }
  }

  // The Cell compares the epoch before it looks for an earlier outcome.
  action commit(kind) = all {
    s.pc == "decide",
    saved.epoch == 0,
    s.known == s.epoch or fault == "epoch",
    not(s.claimed and kind == "accepted"),
    s' = { ...s,
      results: s.results.set(stream, { epoch: s.epoch, kind: kind, own: true }),
      history: s.history.append({ target: stream, kind: kind }),
      pc: "sent" }
  }

  // Another claim refuses the acceptance with the code of a rejection, and
  // records nothing.
  action conflict = all {
    s.pc == "decide",
    saved.epoch == 0,
    s.known == s.epoch,
    s.claimed,
    s' = { ...s, pc: "idle", reply: if (fault == "code") "rejected" else "conflict" }
  }

  // The Cell refused the epoch or found an outcome. Only a recorded outcome
  // can answer the request.
  action recover = all {
    s.pc == "decide",
    s.known != s.epoch or saved.epoch != 0,
    s' = { ...s, known: s.epoch, pc: "idle",
      reply: if (found != "miss") found else "unknown" }
  }

  action answer = all {
    s.pc == "sent",
    s' = { ...s, pc: "idle", reply: s.history[s.history.length() - 1].kind }
  }
  action lose = all {
    s.pc.in(Set("decide", "sent")),
    s' = { ...s, pc: "idle", reply: "lost" }
  }

  action release = all { s.claimed, s' = { ...s, claimed: false } }
  action deploy = all {
    s.rule == 1,
    // The process of the old rules stops with its requests.
    s' = { ...s, rule: 2, pc: "idle", reply: if (s.pc == "idle") s.reply else "lost" }
  }
  action restore(keep) = all {
    s.epoch == 1,
    s' = { ...s, epoch: 2, results: if (keep) s.results else Map("B" -> none, "C" -> none) }
  }
  // Another caller's new request takes the free command ID.
  action fresh(kind) = all {
    s.epoch == 2,
    s.results.get("B").epoch == 0,
    s' = { ...s, results: s.results.set("B", { epoch: 2, kind: kind, own: false }) }
  }

  action step = any {
    receive,
    commit("accepted"),
    commit("rejected"),
    conflict,
    recover,
    answer,
    lose,
    release,
    deploy,
    restore(true),
    restore(false),
    fresh("accepted"),
    fresh("rejected"),
    s' = s
  }

  val once = s.history.length() <= 1
  val fixed = s.history.indices().forall(i => s.history[i].target == target(s.first.rule))
  // The caller believes an outcome only if its own request had it.
  val proven = s.reply.in(Set("accepted", "rejected")) implies
    s.history.indices().exists(i => s.history[i].kind == s.reply)
  val safety = once and fixed and proven
}
