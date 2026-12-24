// Two clients decide on one stream, conflict, retry and recover a lost
// reply.
module Decisions {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type State = {
    log: List[{ id: int, payload: int, expected: int }],
    // The version that each command ID committed, or 0.
    saved: int -> int,
    pc: int -> str,
    expected: int -> int,
    // The version that each client was told, or 0 for a mismatched payload.
    reply: int -> int,
    ids: int -> int,
    payload: int -> int,
    lost: Set[int]
  }
  var s: State

  pure val clients = Set(1, 2)
  // Both clients use the same value, or each uses its own.
  pure val choices = Set(Map(1 -> 1, 2 -> 1), Map(1 -> 1, 2 -> 2))

  action init = {
    nondet ids = choices.oneOf()
    nondet payload = choices.oneOf()
    s' = {
      log: [],
      saved: clients.mapBy(_ => 0),
      pc: clients.mapBy(_ => "read"),
      expected: clients.mapBy(_ => 0),
      reply: clients.mapBy(_ => 0),
      ids: ids,
      payload: payload,
      lost: Set()
    }
  }

  action read(i) = {
    nondet prefix = 0.to(s.log.length()).oneOf()
    all {
      s.pc.get(i) == "read",
      s' = { ...s, expected: s.expected.set(i, prefix), pc: s.pc.set(i, "commit") }
    }
  }

  action commit(i) = {
    val id = s.ids.get(i)
    all {
      s.pc.get(i) == "commit",
      s.log.length() < 3,
      s.saved.get(id) == 0 or fault == "dedup",
      s.expected.get(i) == s.log.length() or fault == "cas",
      s' = { ...s,
        log: s.log.append({ id: id, payload: s.payload.get(i), expected: s.expected.get(i) }),
        saved: s.saved.set(id, s.log.length() + 1),
        pc: s.pc.set(i, "pending") }
    }
  }

  action conflict(i) = all {
    s.pc.get(i) == "commit",
    s.expected.get(i) != s.log.length(),
    s.saved.get(s.ids.get(i)) == 0,
    s' = { ...s, pc: s.pc.set(i, "read") }
  }

  action resolve(i) = {
    val v = s.saved.get(s.ids.get(i))
    all {
      s.pc.get(i).in(Set("commit", "lookup", "pending")),
      v > 0,
      s' = { ...s,
        reply: s.reply.set(i,
          if (s.log[v - 1].payload != s.payload.get(i)) 0
          else if (fault == "latest" and s.pc.get(i) == "lookup") s.log.length()
          else v),
        pc: s.pc.set(i, "done") }
    }
  }

  action lose(i) = all {
    s.pc.get(i) == "pending",
    not(i.in(s.lost)),
    s' = { ...s, pc: s.pc.set(i, "lookup"), lost: s.lost.union(Set(i)) }
  }

  action step = {
    nondet i = clients.oneOf()
    any {
      read(i),
      commit(i),
      conflict(i),
      resolve(i),
      lose(i),
      s' = s
    }
  }

  val fresh = s.log.indices().forall(i => s.log[i].expected == i)
  val unique = s.log.indices().map(i => s.log[i].id).size() == s.log.length()
  val original = clients.forall(i => s.pc.get(i) == "done" implies {
    val v = s.saved.get(s.ids.get(i))
    s.reply.get(i) == (if (s.log[v - 1].payload == s.payload.get(i)) v else 0)
  })
  val safety = fresh and unique and original
}
