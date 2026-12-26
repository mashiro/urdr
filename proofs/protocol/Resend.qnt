// A caller prepares one request, looks it up and sends it, also after it was
// answered. Replies get lost, the server's target rules change, a restore
// drops or keeps the outcome, and a new request in the restored database has
// the same command ID. Some servers forget outcomes, their clocks differ and
// each has another retention. Some are too old to know what a question or a
// prepared request is. Some callers may not run the command. An attempt may
// stop between its last look at the clock and its commit, and goes on after its
// caller gave up.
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
  // It stays for as long as its server keeps it ("server") or the prepared
  // request may be decided ("request"). With "told", the prepared request was
  // answered with it and it can still go like the first kind.
  type Outcome = { epoch: int, kind: str, own: bool, stays: str }
  // An attempt that the database runs. Until it holds the key of the outcome, it
  // waits for it. Then it looks at its clock for the last time, and commits this
  // at any time later. No kind stands for no attempt.
  type Attempt = { target: str, kind: str, ahead: int, holds: bool }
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
    // The request has a time until which it may be decided. One that was
    // prepared for a server that forgets nothing has none.
    timed: bool,
    // The server that has the request forgets outcomes, and keeps them for less
    // time than the request may be sent.
    forgets: bool,
    short: bool,
    time: int,
    // How far the clock of the process that has the request is ahead.
    ahead: int,
    // What the server does with the request, and what the caller knows.
    pc: str,
    pending: Attempt,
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
    // The caller was told that nothing was decided yet, and something was.
    misled: bool,
    // Every decision of the caller's request, also those a restore dropped.
    history: List[{ target: str, kind: str, plain: bool }]
  }
  var s: State

  pure val none = { epoch: 0, kind: "", own: false, stays: "server" }
  pure val nobody = { target: "", kind: "", ahead: 0, holds: false }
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
        first: { epoch: 1, rule: 1 }, stale: false, timed: forgets, forgets: forgets, short: short, time: 0, ahead: 0,
        pc: "new", pending: nobody, sent: false, reply: "none", allowed: allowed, claimed: claimed, billed: false,
        over: false, broken: false, misled: false, history: []
      }
    }
  }

  // The server's rules pick the stream. They are those of the request, or the
  // request is refused.
  val stream = target(s.rule)
  val saved = s.results.get(stream)

  // An outcome of another epoch than the request's first one is not its own.
  // Its own request gets it for as long as the server has it.
  def found(ahead) =
    if (saved.epoch == 0 or (fault == "hide" and s.timed and s.time + ahead >= before)) "miss"
    else if (saved.epoch == s.first.epoch or fault == "adopt") saved.kind
    else "other"

  // Until its time, a request without an outcome was not decided. Then nobody
  // can tell, and it is over once no clock is before its time.
  def ended(ahead) =
    if (not(s.timed) or s.time + ahead < before) "no"
    else if (s.time + ahead < before + skew) "later"
    else "expired"

  // The request is over only when no attempt can commit any more. The server
  // makes sure of that by ending the one that holds the key, or says that it
  // cannot tell. One that still waits for the key finds that it is late.
  def told(reply, ends) =
    val runs = s.pending.holds and fault != "unsettled"
    val safe = if (reply == "expired" and runs and not(ends)) "later" else reply
    { ...s, reply: safe, over: s.over or safe == "expired",
      misled: s.misled or (safe == "undecided" and s.history.length() != 0),
      pending: if (safe == "expired" and runs) nobody else s.pending,
      billed: s.billed or (safe == "accepted" and s.sent) }

  def decided(on, kind) = { ...s,
    results: s.results.set(on, { epoch: s.epoch, kind: kind, own: true, stays: "request" }),
    history: s.history.append({ target: on, kind: kind, plain: false }),
    broken: s.broken or s.over }

  // The prepared request finds an outcome. It lasts for as long as the request
  // may be decided before anybody is told of it.
  def finds(state, got) =
    if (not(got.in(Set("accepted", "rejected"))) or saved.stays == "request") state
    else { ...state, results: state.results.set(stream, { ...saved, stays: if (fault == "unheld") "told" else "request" }) }

  // The caller also sends the same command without preparing it, under the same
  // command ID. The server keeps that outcome as long as it keeps any. After the
  // time of the prepared request it is a new command.
  action plain(kind) = all {
    not(s.pc.in(Set("new", "decide"))),
    s.allowed, not(s.over), not(s.timed) or s.time < before,
    { epoch: s.epoch, rule: s.rule } == s.first,
    saved.epoch == 0, not(s.pending.holds),
    s' = { ...s, results: s.results.set(stream, { epoch: s.epoch, kind: kind, own: true, stays: "server" }),
      history: s.history.append({ target: stream, kind: kind, plain: true }) }
  }

  // An old server runs whatever reaches the command's own RPC.
  action probed = all {
    fault == "probe",
    s.old,
    s.pc.in(Set("new", "idle")),
    saved.epoch == 0,
    s' = decided(stream, "accepted")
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
      timed: s.forgets, known: if (fault == "memory") s.known else s.epoch, pc: "idle", billed: s.billed or fault == "question" }
  }

  // A caller with a fixed contract prepares without asking. The contract is
  // from the start of the caller, and it may know that it is old. The server may
  // have forgotten nothing then.
  action fix(timed) = all {
    s.pc == "new",
    s' = { ...s, timed: timed, first: { epoch: 1, rule: 1 }, pc: "idle" }
  }

  // An old server does not answer. Without an outcome, an earlier one may be
  // gone with a restore or with time. A Cell server that does not know prepared
  // requests has no outcome either once it forgot one, and does not say so.
  action lookup(ahead, ends) = all {
    s.pc == "idle",
    val got = found(ahead)
    val answer =
      if (s.old)
        if (fault == "silence" or (fault == "absent" and got == "miss")) "undecided" else "unsupported"
      else if (not(s.allowed) and fault != "open") "denied"
      else if (s.first.rule != s.rule) "incompatible"
      else if (got != "miss") got
      else if (s.first.epoch != s.epoch) "unknown"
      else if (ended(ahead) == "expired") (if (fault == "vague") "undecided" else "expired")
      else if (ended(ahead) == "later") (if (fault == "hasty") "undecided" else "later")
      else "undecided"
    s' = finds({ ...told(answer, ends), billed: s.billed or (fault == "question" and answer == "undecided") }, answer)
  }

  action receive(ahead, ends) = all {
    s.pc == "idle",
    // The process reads the epoch again when the request names another one.
    val known = if (s.first.epoch != s.known) s.epoch else s.known
    val got = found(ahead)
    val now = { ...s, sent: true, ahead: ahead }
    if (s.old and fault != "cellid")
      // The client does not turn to the command's own RPC, which would run it.
      if (fault == "fallback" and saved.epoch == 0)
        s' = { ...decided(stream, "accepted"), sent: true, reply: "accepted", billed: true }
      else
        s' = { ...now, reply: "unsupported" }
    else if (not(s.allowed))
      s' = { ...now, reply: "denied" }
    else if (s.first.rule != s.rule and fault != "rule")
      s' = { ...now, reply: "incompatible" }
    else if (got != "miss")
      s' = finds({ ...now, known: known, reply: got, billed: s.billed or got == "accepted" }, got)
    else if (s.first.epoch != known and fault != "retag")
      s' = { ...now, known: known, reply: "unknown" }
    else if (ended(ahead) != "no" and fault != "late" and fault != "cellid")
      s' = { ...told(ended(ahead), ends), sent: true, ahead: ahead, known: known }
    else
      s' = { ...now, known: known, reply: "none", pc: "decide" }
  }

  // The Cell compares the epoch before it looks for an earlier outcome. A Cell
  // server that does not know prepared requests finds no command ID in one.
  action start(kind) = all {
    s.pc == "decide",
    s.pending.kind == "",
    saved.epoch == 0,
    s.known == s.epoch or fault == "epoch",
    not(s.old) or fault == "cellid",
    ended(s.ahead) == "no" or fault == "late" or (fault == "cellid" and s.old),
    not(s.claimed and kind == "accepted"),
    s' = { ...s, pending: { target: stream, kind: kind, ahead: s.ahead, holds: false }, pc: "wait" }
  }
  // The caller of the attempt may be gone from here on.
  action take = all {
    s.pending.kind != "",
    not(s.pending.holds),
    s.results.get(s.pending.target).epoch == 0,
    ended(s.pending.ahead) == "no" or fault == "wait" or fault == "late" or fault == "cellid",
    s' = { ...s, pending: { ...s.pending, holds: true } }
  }
  action commit = all {
    s.pending.holds,
    s.results.get(s.pending.target).epoch == 0,
    s' = { ...decided(s.pending.target, s.pending.kind), pending: nobody, pc: if (s.pc == "wait") "sent" else s.pc }
  }
  action abort = all {
    s.pending.kind != "",
    s' = { ...s, pending: nobody, pc: if (s.pc == "wait") "idle" else s.pc, reply: if (s.pc == "wait") "lost" else s.reply }
  }

  // Another claim refuses the acceptance with the code of a rejection, and
  // records nothing.
  action conflict = all {
    s.pc == "decide",
    s.pending.kind == "",
    saved.epoch == 0,
    s.known == s.epoch,
    s.claimed,
    s' = { ...s, pc: "idle", reply: if (fault == "code") "rejected" else "conflict" }
  }

  // The Cell refused the request, its epoch or its time, or found an outcome.
  // Only a recorded outcome can answer the request.
  action recover(ends) = all {
    s.pc == "decide",
    s.known != s.epoch or saved.epoch != 0 or ended(s.ahead) != "no" or s.old,
    val got = found(s.ahead)
    val answer =
      if (s.old) "unsupported"
      else if (got != "miss") got
      else if (s.known != s.epoch) "unknown"
      else ended(s.ahead)
    s' = finds({ ...told(answer, ends), known: s.epoch, pc: "idle" }, answer)
  }

  action answer = all {
    s.pc == "sent",
    s' = { ...told(s.history[s.history.length() - 1].kind, false), pc: "idle" }
  }
  action lose = all {
    s.pc.in(Set("decide", "wait", "sent")),
    s' = { ...s, pc: "idle", reply: "lost" }
  }

  action tick = all { s.time < 4, s' = { ...s, time: s.time + 1 } }
  // A process removes an outcome when it is over by its own clock. The outcome
  // stays for as long as the request may be decided, whatever the retention of
  // the server that recorded it: for ever if the request has no time.
  action forget(ahead) = all {
    s.forgets or s.timed,
    val brief = s.results.get("B").stays != "request"
    all {
    (brief and s.forgets) or (s.timed and s.time + ahead >= before + skew) or fault == "early" or (fault == "brief" and s.short)
      or (fault == "endless" and s.time + ahead >= before + skew),
    s.results.get("B").own,
    // An outcome of a command without preparation that went before the prepared
    // request found it counts for nothing.
    s' = { ...s, results: s.results.set("B", none), history: if (s.results.get("B").stays == "server") [] else s.history }
    }
  }
  // Another server has another retention, or none. A request is decided by
  // whichever it reaches.
  action configure(forgets, short) = all { short implies forgets, s' = { ...s, forgets: forgets, short: short } }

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
    // The process of the old rules stops with its requests. The database may
    // still commit what it was sent.
    s' = { ...s, rule: 2, pc: if (s.pc == "new") "new" else "idle",
      reply: if (s.pc.in(Set("new", "idle"))) s.reply else "lost" }
  }
  action restore(keep) = all {
    s.epoch == 1,
    // No attempt goes on in the restored database.
    s' = { ...s, epoch: 2, pending: nobody, pc: if (s.pc == "wait") "idle" else s.pc,
      reply: if (s.pc == "wait") "lost" else s.reply, results: if (keep) s.results else Map("B" -> none, "C" -> none) }
  }
  // Another caller's new request takes the free command ID. In one epoch, two
  // requests with one command ID are the same request.
  action fresh(kind) = all {
    s.epoch == 2,
    s.pc != "new",
    s.first.epoch == 1,
    s.results.get("B").epoch == 0,
    s' = { ...s, results: s.results.set("B", { epoch: 2, kind: kind, own: false, stays: "server" }) }
  }

  action step = any {
    probed,
    prepare,
    fix(true),
    fix(false),
    nondet ahead = Set(0, 1).oneOf()
    nondet ends = Set(true, false).oneOf()
    any { lookup(ahead, ends), receive(ahead, ends), recover(ends), forget(ahead) },
    start("accepted"),
    start("rejected"),
    take,
    commit,
    abort,
    conflict,
    answer,
    lose,
    tick,
    configure(false, false),
    configure(true, false),
    configure(true, true),
    restart,
    route,
    release,
    deploy,
    restore(true),
    restore(false),
    fresh("accepted"),
    fresh("rejected"),
    plain("accepted"),
    plain("rejected"),
    s' = s
  }

  val once = s.history.length() <= 1
  val fixed = s.history.indices().forall(i => s.history[i].plain or s.history[i].target == target(s.first.rule))
  // The caller believes an outcome only if its own request had it.
  val proven = s.reply.in(Set("accepted", "rejected")) implies
    s.history.indices().exists(i => s.history[i].kind == s.reply)
  // Neither a question nor an unprepared request decides anything.
  val quiet = s.sent or s.history.indices().forall(i => s.history[i].plain)
  // A new request that asked the server is for what the server is now.
  val current = not(s.stale)
  // The server says that nothing was decided so far only when that is certain.
  // An attempt may still be on its way.
  val honest = not(s.misled)
  // Nothing is decided after a caller was told that the request is over.
  val final = not(s.broken)
  // No request is over whose outcome the server still has.
  val kept = s.reply == "expired" implies
    not(s.results.get(target(s.first.rule)).own and s.results.get(target(s.first.rule)).epoch == s.first.epoch)
  // Whoever counts successful commands counts none for a question.
  val counted = s.billed implies s.history.indices().exists(i => s.history[i].kind == "accepted")
  // A caller that may not run the command learns nothing about it.
  val private = not(s.allowed) implies s.reply.in(Set("none", "lost", "denied", "unsupported"))
  val safety = once and fixed and proven and quiet and current and honest and final and kept and counted and private
}
