// An operator reads the history of two shards from the newest entry on, while
// other operators add entries. An ID holds the time and then the shard, so two
// entries can have the same time. The clock of a writer can be behind.
module RequestPages {
  pure val fault = "normal"
  // The time is id / 2 and the shard is id % 2.
  pure val ids = 2.to(5)
  type State = { stored: Set[int], first: Set[int], listed: List[int],
    before: int, done: bool }
  var s: State

  pure def newest(those: Set[int]): int = those.fold(0, (a, b) => if (a > b) a else b)

  action init = {
    nondet stored = ids.powerset().oneOf()
    s' = { stored: stored, first: stored, listed: [], before: 6, done: false }
  }
  // A page has one entry. It needs the newest one of each shard.
  action page = {
    val left = s.stored.filter(id => id < s.before)
    val shard = left.filter(id => id % 2 == 0)
    val found = newest(if (fault == "shard" and shard != Set()) shard else left)
    all {
      not(s.done),
      if (left == Set()) s' = { ...s, done: true }
      else s' = { ...s, listed: s.listed.append(found),
        before: if (fault == "time") found / 2 * 2
          else if (fault == "again") found + 1 else found },
    }
  }
  action add = {
    nondet id = ids.oneOf()
    all { not(s.stored.contains(id)), s' = { ...s, stored: s.stored.union(Set(id)) } }
  }
  action step = any { all { s.listed.length() < 5, page }, add, s' = s }

  val complete = s.done implies s.first.forall(id =>
    s.listed.indices().exists(i => s.listed[i] == id))
  val ordered = s.listed.indices().forall(i => i == 0 or s.listed[i] < s.listed[i - 1])
  val safety = complete and ordered
}
