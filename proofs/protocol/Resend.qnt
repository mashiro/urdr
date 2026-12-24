// A caller prepares one request, looks it up and sends it, also after it was
// answered. Replies get lost, the server's target rules change, a restore
// drops or keeps the outcome, and a new request in the restored database has
// the same command ID. Some servers forget outcomes, their clocks differ and
// their retention changes. Some are too old to know what a question or a
// prepared request is. Some callers may not run the command.
//
// The model leaves out a caller that stops after it sent a request and before
// it saved it, while the server is restored or its rules change, unless the
// caller has a fixed contract. Another caller prepares another request, and
// only a durable record of sends can prevent it.
module Resend {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  // The request may be decided before time 2. One clock may be 1 ahead of
  // another, which is the clock skew that the servers allow for.
  pure val before = 2
  pure val skew = if (fault == "clock") 0 else 1

  // What a target recorded under the command ID. Epoch 0 stands for nothing.
  type Outcome = { epoch: int, kind: str, own: bool }
  type State = {
    epoch: int,
    // The epoch that the server's process last read.
    known: int,
    rule: int,
    // The next request reaches a server without the service for prepared
    // requests, or a Cell server that does not know them.
    old: bool,
    results: str -> Outcome,
    // The epoch and rules in the prepared request.
    first: { epoch: int, rule: int },
    // The request was prepared for an epoch or rules that had ended.
    stale: bool,
    // The server forgets outcomes, and does so too early for the request until
    // its time is nearer.
    forgets: bool,
    short: bool,
    time: int,
    // How far the clock of the process that has the request is ahead.
    ahead: int,
    // What the server does with the request, and what the caller knows.
    pc: str,
    sent: bool,
    reply: str,
    // The caller may run the command.
    allowed: bool,
    // Another stream holds the value that an acceptance claims.
    claimed: bool,
    // The interceptors of the server saw the command succeed.
    billed: bool,
    // The caller was told that the request is over, and it was decided after.
    over: bool,
    broken: bool,
    // Every decision of the caller's request, also those a restore dropped.
    history: List[{ target: str, kind: str }]
  }
  var s: State

  pure val none = { epoch: 0, kind: "", own: false }
  pure def target(rule) = if (rule == 1) "B" else "C"

  action init = {
    nondet claimed = Set(true, false).oneOf()
    nondet forgets = Set(true, false).oneOf()
    nondet short = Set(true, false).oneOf()
    nondet old = Set(true, false).oneOf()
    nondet allowed = Set(true, false).oneOf()
    all {
      short implies forgets,
      s' = {
        epoch: 1, known: 1, rule: 1, old: old, results: Map("B" -> none, "C" -> none),
        first: { epoch: 1, rule: 1 }, stale: false, forgets: forgets, short: short, time: 0, ahead: 0,
        pc: "new", sent: false, reply: "none", allowed: allowed, claimed: claimed, billed: false,
        over: false, broken: false, history: []
      }
    }
  }

  // The server's rules pick the stream. They are those of the request, or the
  // request is refused.
  val stream = target(s.rule)
  val saved = s.results.get(stream)

  // An outcome of another epoch than the request's first one is not its own.
  // One that has expired by the clock of the process may count as missing.
  def found(ahead, expires) =
    if (saved.epoch == 0 or (expires and s.forgets and s.time + ahead >= before)) "miss"
    else if (saved.epoch == s.first.epoch or fault == "adopt") saved.kind
    else "other"

  // Until its time, a request without an outcome was not decided. Then nobody
  // can tell, and it is over once no clock is before its time.
  def ended(ahead) =
    if (not(s.forgets) or s.time + ahead < before) "no"
    else if (s.time + ahead < before + skew) "later"
    else "expired"

  // A server with a shorter retention than the request asks for decides it
  // only when its time is near.
  def early(ahead) = s.short and s.time + ahead < before - 1

  def told(reply) = { ...s, reply: reply, over: s.over or reply == "expired",
    billed: s.billed or (reply == "accepted" and s.sent) }

  def decided(kind) = { ...s,
    results: s.results.set(stream, { epoch: s.epoch, kind: kind, own: true }),
    history: s.history.append({ target: stream, kind: kind }),
    broken: s.broken or s.over }

  // An old server runs whatever reaches the command's own RPC.
  action probed = all {
    fault == "probe",
    s.old,
    s.pc.in(Set("new", "idle")),
    saved.epoch == 0,
    s' = decided("accepted")
  }

  // Preparing asks the Cell which epoch it is in. The caller and the server
  // both remember an earlier answer, which was for epoch 1 and rule 1.
  action prepare = all {
    s.allowed,
    s.pc == "new" or (fault == "reprepare" and s.pc == "idle" and s.reply.in(Set("incompatible", "unknown"))),
    not(s.old),
    val first =
      if (fault == "cache") { epoch: 1, rule: 1 }
      else if (fault == "memory") { epoch: s.known, rule: s.rule }
      else { epoch: s.epoch, rule: s.rule }
    s' = { ...s, first: first, stale: first != { epoch: s.epoch, rule: s.rule },
      known: if (fault == "memory") s.known else s.epoch, pc: "idle", billed: s.billed or fault == "question" }
  }

  // A caller with a fixed contract prepares without asking. The contract is
  // from the start of the caller, and it may know that it is old.
  action fix = all {
    s.pc == "new",
    s' = { ...s, first: { epoch: 1, rule: 1 }, pc: "idle" }
  }

  // An old server does not answer. Without an outcome, an earlier one may be
  // gone with a restore or with time.
  action lookup(ahead, expires) = all {
    s.pc == "idle",
    val got = found(ahead, expires)
    val answer =
      if (s.old) (if (fault == "silence") "undecided" else "unsupported")
      else if (not(s.allowed) and fault != "open") "denied"
      else if (s.first.rule != s.rule) "incompatible"
      else if (got != "miss") got
      else if (s.first.epoch != s.epoch) "unknown"
      else if (ended(ahead) == "expired") (if (fault == "vague") "undecided" else "expired")
      else if (ended(ahead) == "later") (if (fault == "hasty") "undecided" else "later")
      else "undecided"
    s' = { ...told(answer), billed: s.billed or (fault == "question" and answer == "undecided") }
  }

  action receive(ahead, expires) = all {
    s.pc == "idle",
    // The process reads the epoch again when the request names another one.
    val known = if (s.first.epoch != s.known) s.epoch else s.known
    val got = found(ahead, expires)
    val now = { ...s, sent: true, ahead: ahead }
    if (s.old and fault != "cellid")
      // The client does not turn to the command's own RPC, which would run it.
      if (fault == "fallback" and saved.epoch == 0)
        s' = { ...decided("accepted"), sent: true, reply: "accepted", billed: true }
      else
        s' = { ...now, reply: "unsupported" }
    else if (not(s.allowed))
      s' = { ...now, reply: "denied" }
    else if (s.first.rule != s.rule and fault != "rule")
      s' = { ...now, reply: "incompatible" }
    else if (got != "miss")
      s' = { ...now, known: known, reply: got, billed: s.billed or got == "accepted" }
    else if (s.first.epoch != known and fault != "retag")
      s' = { ...now, known: known, reply: "unknown" }
    else if (ended(ahead) != "no" and fault != "late" and fault != "cellid")
      s' = { ...now, known: known, reply: ended(ahead), over: s.over or ended(ahead) == "expired" }
    else if (early(ahead))
      s' = { ...now, known: known, reply: if (fault == "brief") "expired" else "later", over: s.over or fault == "brief" }
    else
      s' = { ...now, known: known, reply: "none", pc: "decide" }
  }

  // The Cell compares the epoch before it looks for an earlier outcome. A Cell
  // server that does not know prepared requests finds no command ID in one.
  action commit(kind) = all {
    s.pc == "decide",
    saved.epoch == 0,
    s.known == s.epoch or fault == "epoch",
    not(s.old) or fault == "cellid",
    ended(s.ahead) == "no" or fault == "late" or (fault == "cellid" and s.old),
    not(s.claimed and kind == "accepted"),
    s' = { ...decided(kind), pc: "sent" }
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

  // The Cell refused the request, its epoch or its time, or found an outcome.
  // Only a recorded outcome can answer the request.
  action recover = all {
    s.pc == "decide",
    s.known != s.epoch or saved.epoch != 0 or ended(s.ahead) != "no" or s.old,
    val got = found(s.ahead, false)
    val answer =
      if (s.old) "unsupported"
      else if (got != "miss") got
      else if (s.known != s.epoch) "unknown"
      else ended(s.ahead)
    s' = { ...told(answer), known: s.epoch, pc: "idle" }
  }

  action answer = all {
    s.pc == "sent",
    s' = { ...told(s.history[s.history.length() - 1].kind), pc: "idle" }
  }
  action lose = all {
    s.pc.in(Set("decide", "sent")),
    s' = { ...s, pc: "idle", reply: "lost" }
  }

  action tick = all { s.forgets, s.time < 4, s' = { ...s, time: s.time + 1 } }
  // A process removes an outcome when it is over by its own clock.
  action forget(ahead) = all {
    s.forgets,
    s.time + ahead >= before + skew or fault == "early",
    s.results.get("B").own,
    s' = { ...s, results: s.results.set("B", none) }
  }
  // Another version of the server has another retention.
  action configure = all { s.forgets, s' = { ...s, short: not(s.short) } }

  // A caller that lost the request prepares the same one again. Its deadline
  // comes from the event that it is sent for.
  action restart = all {
    s.pc == "idle",
    s.first == { epoch: s.epoch, rule: s.rule },
    not(s.old),
    s' = { ...s, reply: "lost", time: if (fault == "deadline") 0 else s.time, over: s.over and fault != "deadline" }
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
    fix,
    nondet ahead = Set(0, 1).oneOf()
    nondet expires = Set(true, false).oneOf()
    any { lookup(ahead, expires), receive(ahead, expires), forget(ahead) },
    commit("accepted"),
    commit("rejected"),
    conflict,
    recover,
    answer,
    lose,
    tick,
    configure,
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
  // A new request that asked the server is for what the server is now.
  val current = not(s.stale)
  // The server says that nothing was decided only when that is certain.
  val honest = s.reply == "undecided" implies s.history.length() == 0
  // Nothing is decided after a caller was told that the request is over.
  val final = not(s.broken)
  // Whoever counts successful commands counts none for a question.
  val counted = s.billed implies s.history.indices().exists(i => s.history[i].kind == "accepted")
  // A caller that may not run the command learns nothing about it.
  val private = not(s.allowed) implies s.reply.in(Set("none", "lost", "denied", "unsupported"))
  val safety = once and fixed and proven and quiet and current and honest and final and counted and private
}
