// One shard is restored up to two times, from the first backup or a later one,
// or changes its epoch in place, also while it is isolated. Two processes open
// it, append events and acknowledge them. Each can stay open through a restore and
// has a transaction in flight. An event ID is an epoch and a sequence number. The number is shared by whatever
// event is at that place, so the epoch must tell the histories apart.
//
// Holds has the subscribers and Queries the reads. The model has none of these: a grant that the
// restore revokes, the epoch in an HTTP request, the end of a token's query
// period, a schedule that waits for an operator, and the version of a
// FoundationDB cluster.
//
// The operator stops the processes until Isolate has fenced the restored
// storage. Without this nothing can tell it from the original.
module Restore {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type ID = { epoch: int, seq: int, event: int }
  // A transaction read the storage in the epoch seen. It appends an event, or
  // acknowledges the one at place after its handler returned.
  type Tx = { kind: str, seen: int, place: int }
  type Past = { epoch: int, end: int }
  type State = {
    log: List[int],
    epoch: int,
    // The past epochs, with the last sequence number of each.
    history: List[Past],
    phase: str,
    ack: int,
    // The rest lies outside the storage, and a restore does not undo it.
    backup: { log: List[int], epoch: int, history: List[Past], ack: int },
    fresh: int,
    restores: int,
    events: int,
    issued: Set[ID],
    handled: Set[int],
    opened: int -> int,
    tx: int -> Tx
  }
  var s: State

  pure val processes = Set(1, 2)
  pure val idle: Tx = { kind: "idle", seen: 0, place: 0 }

  // The backup has one event that nobody acknowledged.
  action init = s' = {
    log: [1],
    epoch: 0,
    history: [],
    phase: "open",
    ack: 0,
    backup: { log: [1], epoch: 0, history: [], ack: 0 },
    fresh: 0,
    restores: 0,
    events: 1,
    issued: Set({ epoch: 0, seq: 1, event: 1 }),
    handled: Set(),
    opened: processes.mapBy(_ => 0),
    tx: processes.mapBy(_ => idle)
  }

  action restore = all {
    s.restores < 2,
    s' = { ...s, log: s.backup.log, epoch: s.backup.epoch, history: s.backup.history, ack: s.backup.ack,
      phase: "restored", restores: s.restores + 1 }
  }

  action save = all {
    s.phase == "open",
    s' = { ...s, backup: { log: s.log, epoch: s.epoch, history: s.history, ack: s.ack } }
  }

  // Isolate first refuses the writers of the epoch and then records its end.
  // FoundationDB takes a transaction for each step, PostgreSQL one for both.
  action fence = all {
    s.phase.in(Set("open", "restored", "ended", "isolated")),
    s.fresh < 2,
    fault != "order" or s.phase != "open",
    s' = { ...s,
      epoch: if (fault == "reuse") 1 else s.fresh + 1,
      fresh: s.fresh + 1,
      history: if (s.phase == "ended") s.history else s.history.append({ epoch: s.epoch, end: 0 }),
      phase: if (s.phase == "ended") "isolated" else "fenced" }
  }

  action end = {
    val last = s.history.length() - 1
    all {
      s.phase == "fenced",
      s' = { ...s, history: s.history.replaceAt(last, { ...s.history[last], end: s.log.length() }), phase: "isolated" }
    }
  }

  // The fault records the end while the writers of the epoch go on.
  action endFirst = all {
    fault == "order",
    s.phase == "open",
    s' = { ...s, history: s.history.append({ epoch: s.epoch, end: s.log.length() }), phase: "ended" }
  }

  action resume = all {
    s.phase == "isolated",
    s' = { ...s, phase: "open" }
  }

  action open(p) = all {
    s.phase == "open" or (fault == "early" and s.phase == "fenced"),
    s' = { ...s, opened: s.opened.set(p, s.epoch), tx: s.tx.set(p, idle) }
  }

  // Every transaction compares the stored epoch to the one of its process.
  action begin(p, kind) = {
    val place = s.ack + 1
    all {
      s.tx.get(p).kind == "idle",
      s.epoch == s.opened.get(p) or fault == "check",
      kind == "append" or place <= s.log.length(),
      s' = { ...s,
        tx: s.tx.set(p, { kind: kind, seen: s.epoch, place: if (kind == "append") 0 else place }),
        handled: if (kind == "append") s.handled else s.handled.union(Set(s.log[place - 1])) }
    }
  }

  // The fence conflicts with a transaction that read before it.
  action commit(p) = {
    val tx = s.tx.get(p)
    val seq = s.log.length() + 1
    val after = { ...s, tx: s.tx.set(p, idle) }
    all {
      tx.kind != "idle",
      s.phase != "restored",
      s.epoch == tx.seen or fault == "fence",
      if (tx.kind == "append") all {
        seq <= 2,
        s' = { ...after,
          log: s.log.append(s.events + 1),
          events: s.events + 1,
          issued: s.issued.union(Set({ epoch: s.opened.get(p), seq: seq, event: s.events + 1 })) }
      } else all {
        s.ack == tx.place - 1,
        s' = { ...after, ack: tx.place }
      }
    }
  }

  action step = {
    nondet p = processes.oneOf()
    nondet kind = Set("append", "acknowledge").oneOf()
    any {
      restore,
      save,
      fence,
      end,
      endFirst,
      resume,
      open(p),
      begin(p, kind),
      commit(p),
      s' = s
    }
  }

  // A reader takes the epoch of an event from the ends of the past ones.
  def epochAt(seq: int): int = {
    val past = s.history.indices().filter(i => seq <= s.history[i].end)
    if (past == Set()) s.epoch
    else s.history[past.fold(s.history.length(), (least, i) => if (i < least) i else least)].epoch
  }

  // No two events ever get one ID.
  val unique = s.issued.forall(a => s.issued.forall(b =>
    a.epoch == b.epoch and a.seq == b.seq implies a.event == b.event))
  // An event that is still there keeps the ID it was given.
  val stable = s.phase == "fenced" or s.log.indices().forall(i =>
    { epoch: epochAt(i + 1), seq: i + 1, event: s.log[i] }.in(s.issued))
  // No acknowledged event is left unhandled.
  val covered = s.log.indices().forall(i => i < s.ack implies s.log[i].in(s.handled))
  // A wait takes a token of the current epoch only, and never ends for an event
  // that nobody handled.
  val truthful = s.issued.forall(t =>
    (t.epoch == s.epoch or fault == "token") and t.seq <= s.ack implies t.event.in(s.handled))
  // A process takes an ID, token or cursor of an epoch that it does not know for
  // one from before a restore. It says so only after the storage confirmed that
  // the process knows the current epoch. The fault trusts what the process knows.
  def callsOld(p: int, t: ID): bool =
    t.epoch != s.opened.get(p) and (s.epoch == s.opened.get(p) or fault == "judge")
  // Nobody drops an ID of the current epoch because of an old process.
  val fair = s.issued.forall(t => processes.forall(p => callsOld(p, t) implies t.epoch != s.epoch))
  val safety = unique and stable and covered and truthful and fair
}
