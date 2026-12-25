// Streams of two types share an ID and a command ID in one domain.
module Domain {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type State = {
    shards: int,
    log: int -> List[str],
    saved: str -> int,
    applied: Set[str],
    cursor: int -> int
  }
  var s: State

  pure val types = Set("cart", "task")
  pure val lanes = 0.to(2)

  // FNV-1a of type, zero byte and the common ID "same".
  pure def lane(t, n) = (if (t == "cart") 635524227 else 1614986674) % n
  pure def key(t) = if (fault == "id") "cart" else t

  action init = {
    nondet shards = 1.to(3).oneOf()
    s' = {
      shards: shards,
      log: lanes.mapBy(_ => []),
      saved: types.mapBy(_ => 0),
      applied: Set(),
      cursor: lanes.mapBy(_ => 0)
    }
  }

  // Both types submit the same command ID once. A replay observes saved.
  action write(t) = {
    val j = lane(t, s.shards)
    all {
      s.saved.get(key(t)) == 0,
      s' = { ...s,
        saved: s.saved.set(key(t), s.log.get(j).length() + 1),
        log: s.log.setBy(j, events => events.append(t)) }
    }
  }

  action acknowledge(j) = {
    val position = s.cursor.get(j)
    all {
      position < s.log.get(j).length(),
      s' = { ...s,
        applied: s.applied.union(Set(s.log.get(j)[position])),
        cursor: lanes.mapBy(k =>
          if (k == j or fault == "cursor") position + 1 else s.cursor.get(k)) }
    }
  }

  action resize(shards) = all {
    fault == "resize",
    s' = { ...s, shards: shards }
  }

  action step = {
    nondet t = types.oneOf()
    nondet j = lanes.oneOf()
    nondet shards = 1.to(3).oneOf()
    any {
      write(t),
      acknowledge(j),
      resize(shards),
      s' = s
    }
  }

  val original = types.forall(t => {
    val events = s.log.get(lane(t, s.shards))
    val version = s.saved.get(key(t))
    version == 0 or (version.in(1.to(events.length())) and events[version - 1] == t)
  })
  val covered = lanes.forall(j => and {
    s.cursor.get(j) <= s.log.get(j).length(),
    1.to(s.cursor.get(j)).forall(i => s.log.get(j)[i - 1].in(s.applied))
  })
  val safety = original and covered
}
