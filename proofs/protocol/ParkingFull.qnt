// One shard, a clock and workers of two releases that allow one or two parked
// streams. The lane keeps the limit of the last grant and since when its
// parked streams have reached it. Deletion of a parked stream is outside this
// model.
module ParkingFull {
  pure val fault = "normal"
  pure val last = 4
  type State = { now: int, limit: int, parked: int, since: int, began: int }
  var s: State

  pure def full(limit: int, parked: int): bool = limit > 0 and parked >= limit

  // What the lane stores after a change, and in began what is true.
  pure def after(old: State, limit: int, parked: int): State = {
    val was = full(old.limit, old.parked)
    val is = full(limit, parked)
    val began = if (not(is)) 0 else if (was) old.began else old.now
    val since =
      if (fault == "limit" and limit != old.limit) old.since
      else if (not(is)) (if (fault == "stays") old.since else 0)
      else if (old.since > 0 and fault != "retry") old.since
      else old.now
    { ...old, limit: limit, parked: parked, since: since, began: began }
  }
  action init = s' = { now: 1, limit: 0, parked: 0, since: 0, began: 0 }
  action step = any {
    all { s.now < last, s' = { ...s, now: s.now + 1 } },
    // A grant of the shard carries the limit of the worker that asked.
    { nondet limit = Set(1, 2).oneOf() s' = after(s, limit, s.parked) },
    all { s.limit > s.parked, s' = after(s, s.limit, s.parked + 1) },
    // A retry fails again.
    all { s.parked > 0, s' = after(s, s.limit, s.parked) },
    all { s.parked > 0, s' = after(s, s.limit, s.parked - 1) },
    s' = s,
  }
  val reported = s.since == s.began
  val safety = reported
}
