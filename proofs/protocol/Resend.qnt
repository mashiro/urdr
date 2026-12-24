// A caller prepares one request, looks it up and sends it, also after it was
// answered. Replies get lost, the server's target rules change, a restore
// drops or keeps the outcome, and a new request in the restored database has
// the same command ID. Some servers forget outcomes, and some are too old to
// know what a question or a prepared request is.
//
// The model leaves out a caller that stops after it sent a request and before
// it saved it, while the server is restored or its rules change. Such a caller
// prepares another request, and only a durable record of sends can prevent it.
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
    // The next question reaches a server without the service for questions.
    old: bool,
    results: str -> Outcome,
    // The epoch and rules in the prepared request.
    first: { epoch: int, rule: int },
    // The request was prepared for an epoch or rules that had ended.
    stale: bool,
    // The server forgets outcomes, and the time to decide the request is over.
    forgets: bool,
    expired: bool,
    // What the server does with the request, and what the caller knows.
    pc: str,
    sent: bool,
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
    nondet forgets = Set(true, false).oneOf()
    nondet old = Set(true, false).oneOf()
    s' = {
      epoch: 1, known: 1, rule: 1, old: old, results: Map("B" -> none, "C" -> none),
      first: { epoch: 1, rule: 1 }, stale: false, forgets: forgets, expired: false,
      pc: "new", sent: false, reply: "none", claimed: claimed, history: []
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

  // An old server runs whatever reaches the command's own RPC.
  action probed = all {
    fault == "probe",
    s.old,
    s.pc.in(Set("new", "idle")),
    saved.epoch == 0,
    s' = { ...s, results: s.results.set(stream, { epoch: s.epoch, kind: "accepted", own: true }),
      history: s.history.append({ target: stream, kind: "accepted" }) }
  }

  // Preparing asks the Cell which epoch it is in. The caller and the server
  // both remember an earlier answer, which was for epoch 1 and rule 1.
  action prepare = all {
    s.pc == "new" or (fault == "reprepare" and s.pc == "idle" and s.reply.in(Set("incompatible", "unknown"))),
    not(s.old),
    val first =
      if (fault == "cache") { epoch: 1, rule: 1 }
      else if (fault == "memory") { epoch: s.known, rule: s.rule }
      else { epoch: s.epoch, rule: s.rule }
    s' = { ...s, first: first, stale: first != { epoch: s.epoch, rule: s.rule },
      known: if (fault == "memory") s.known else s.epoch, pc: "idle" }
  }

  // An old server does not answer. Without an outcome, an earlier one may be
  // gone with a restore or with time.
  action lookup = all {
    s.pc == "idle",
    s' = { ...s, reply:
      if (s.old) (if (fault == "silence") "undecided" else "unsupported")
      else if (s.first.rule != s.rule) "incompatible"
      else if (found != "miss") found
      else if (s.first.epoch != s.epoch) "unknown"
      else if (s.expired and fault != "vague") "expired"
      else "undecided" }
  }

  action receive = all {
    s.pc == "idle",
    // The process reads the epoch again when the request names another one.
    val known = if (s.first.epoch != s.known) s.epoch else s.known
    if (s.first.rule != s.rule and fault != "rule")
      s' = { ...s, sent: true, reply: "incompatible" }
    else if (found != "miss")
      s' = { ...s, sent: true, known: known, reply: found }
    else if (s.first.epoch != known and fault != "retag")
      s' = { ...s, sent: true, known: known, reply: "unknown" }
    else if (s.expired and fault != "late")
      s' = { ...s, sent: true, known: known, reply: "expired" }
    else
      s' = { ...s, sent: true, known: known, reply: "none", pc: "decide" }
  }

  // The Cell compares the epoch before it looks for an earlier outcome.
  action commit(kind) = all {
    s.pc == "decide",
    saved.epoch == 0,
    s.known == s.epoch or fault == "epoch",
    not(s.expired) or fault == "late",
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

  // The Cell refused the epoch or the time, or found an outcome. Only a
  // recorded outcome can answer the request.
  action recover = all {
    s.pc == "decide",
    s.known != s.epoch or saved.epoch != 0 or s.expired,
    s' = { ...s, known: s.epoch, pc: "idle",
      reply: if (found != "miss") found else if (s.known != s.epoch) "unknown" else "expired" }
  }

  action answer = all {
    s.pc == "sent",
    s' = { ...s, pc: "idle", reply: s.history[s.history.length() - 1].kind }
  }
  action lose = all {
    s.pc.in(Set("decide", "sent")),
    s' = { ...s, pc: "idle", reply: "lost" }
  }

  // The time to decide the request ends for all of its attempts. Only then may
  // the server forget the outcome.
  action expire = all { s.forgets, not(s.expired), s' = { ...s, expired: true } }
  action forget = all {
    s.forgets,
    s.expired or fault == "early",
    s.results.get("B").own,
    s' = { ...s, results: s.results.set("B", none) }
  }
  // A caller that lost the request prepares the same one again. Its deadline
  // comes from the event that it is sent for.
  action restart = all {
    s.pc == "idle",
    s.first == { epoch: s.epoch, rule: s.rule },
    not(s.old),
    s' = { ...s, reply: "lost", expired: s.expired and fault != "deadline" }
  }
  // Servers of two versions serve at once.
  action route = s' = { ...s, old: not(s.old) }

  action release = all { s.claimed, s' = { ...s, claimed: false } }
  action deploy = all {
    s.rule == 1,
    // The process of the old rules stops with its requests.
    s' = { ...s, rule: 2, pc: if (s.pc == "new") "new" else "idle",
      reply: if (s.pc.in(Set("new", "idle"))) s.reply else "lost" }
  }
  action restore(keep) = all {
    s.epoch == 1,
    s' = { ...s, epoch: 2, results: if (keep) s.results else Map("B" -> none, "C" -> none) }
  }
  // Another caller's new request takes the free command ID. In one epoch, two
  // requests with one command ID are the same request.
  action fresh(kind) = all {
    s.epoch == 2,
    s.pc != "new",
    s.first.epoch == 1,
    s.results.get("B").epoch == 0,
    s' = { ...s, results: s.results.set("B", { epoch: 2, kind: kind, own: false }) }
  }

  action step = any {
    probed,
    prepare,
    lookup,
    receive,
    commit("accepted"),
    commit("rejected"),
    conflict,
    recover,
    answer,
    lose,
    expire,
    forget,
    restart,
    route,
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
  // Neither a question nor an unprepared request decides anything.
  val quiet = s.sent or s.history.length() == 0
  // A new request is for what the server is now.
  val current = not(s.stale)
  // The server says that nothing was decided only when that is certain.
  val honest = s.reply == "undecided" implies s.history.length() == 0
  val safety = once and fixed and proven and quiet and current and honest
}
