// What the status says about the timer ledger of a Cell with three shards.
// Migrate makes them require the ledger one after the other and can stop on the
// way. A recovery drops the ledger from all shards at once. The directory can be
// away or be replaced by an empty one, which gets another identity. The status
// reads the first and the last shard and then asks the ledger who it is.
module LedgerStatus {
  pure val fault = "normal"
  pure val shards = 0.to(2)
  type State = { marks: int -> str, directory: str }
  var s: State

  action init = s' = { marks: shards.mapBy(_ => "none"), directory: "first" }
  action step = any {
    // Migrate skips the shards that have the ledger and refuses another one.
    { nondet j = shards.oneOf()
      all { s.directory != "away", s.marks.get(j) == "none",
        shards.filter(i => i < j).forall(i => s.marks.get(i) == s.directory),
        s' = { ...s, marks: s.marks.set(j, s.directory) } } },
    { nondet found = Set("first", "away", "empty").oneOf()
      s' = { ...s, directory: found } },
    s' = { ...s, marks: shards.mapBy(_ => "none") },
  }
  val required = s.marks.get(0)
  val state =
    if (required == "none") "none"
    else if (fault != "first" and s.marks.get(2) != required) "partial"
    else if (s.directory == "away") "unavailable"
    else if (fault != "identity" and s.directory != required) "other"
    else "ready"
  val whole = state == "ready" implies shards.forall(j => s.marks.get(j) == required)
  val same = state == "ready" implies s.directory == required
  val safety = whole and same
}
