// The schedulers of two releases share the due queue of one shard. Worker 1 is
// of the old release and always runs. Workers 2 and 3 are of the new one, which
// may start later or never. Only the new release can run "added", which is due
// first. Both can run "kept". An earlier shard may fail for good, or get commands
// that the worker cannot run as fast as it reads them.
//
// A turn is one round of a worker over all shards, in which it takes or runs one
// command. One round reads only one due command of a shard, which stands for the
// limit of the pages, and the next one goes on behind it. Every attempt
// succeeds. protocol/Timers covers attempts that fail, race or lose their lease,
// and the lease of a worker that stopped is left to the Go tests.
module TimerQueue {
  type State = { fault: str, earlier: str, up: bool, turn: int,
                 timers: str -> str, passed: int -> bool, holder: str -> int }
  var s: State

  // passed tells which workers go on behind "added" in their next round.
  action start(earlier: str, f: str): bool = s' = {
    fault: f, earlier: earlier, passed: Set(1, 2, 3).mapBy(_ => false), up: false, turn: 0,
    timers: Map("added" -> "waiting", "kept" -> "waiting"),
    holder: Map("old" -> 0, "new" -> 0, "all" -> 0)
  }
  action choose(f: str): bool = {
    nondet earlier = Set("healthy", "broken", "flooded").oneOf()
    start(earlier, f)
  }
  action init = choose("")
  // Commit the firing before looking for the command.
  action initFaultClaim = choose("claim")
  // End the round at a shard that fails.
  action initStuckBreak = choose("break")
  // Read a shard until nothing is due there, instead of up to a limit.
  action initStuckFlood = choose("flood")
  // Start every round at the first page, although nothing on it can run here.
  action initStuckPage = choose("page")
  // Let the releases compete for one lease of the shard.
  action initStuckLease = choose("lease")

  def open(name) = s.timers.get(name).in(Set("waiting", "firing"))
  def knows(w, name) = w > 1 or name == "kept"
  def group(w) = if (s.fault == "lease") "all" else if (w == 1) "old" else "new"
  // The command that the worker takes or runs next, or none.
  def chosen(w) = {
    def can(name) = open(name) and (knows(w, name) or (s.fault == "claim" and s.timers.get(name) == "waiting"))
    if (open("added") and not(s.passed.get(w))) (if (can("added")) "added" else "")
    else if (can("kept")) "kept"
    else ""
  }

  action deploy = all { not(s.up), s' = { ...s, up: true, turn: 0 } }
  action cancel = all {
    s.timers.get("added") == "waiting",
    s' = { ...s, timers: s.timers.set("added", "canceled"), turn: 0 }
  }
  action tick(w: int): bool = {
    val reached = not(s.earlier == "broken" and s.fault == "break")
      and not(s.earlier == "flooded" and s.fault == "flood")
    val leased = s.holder.get(group(w)).in(Set(0, w))
    val name = if (reached and leased) chosen(w) else ""
    val due = open("added") or open("kept")
    all {
      w == 1 or s.up,
      s' = { ...s, turn: w,
        // The end of the queue is behind "kept", where the worker starts again.
        passed: s.passed.set(w, reached and leased and s.fault != "page"
          and open("added") and not(s.passed.get(w)) and name == ""),
        holder: if (reached and leased) s.holder.set(group(w), if (due) w else 0) else s.holder,
        timers: if (name == "") s.timers
                else s.timers.set(name, if (s.timers.get(name) == "waiting") "firing" else "fired") }
    }
  }
  action step = any { deploy, cancel, tick(1), tick(2), tick(3), s' = s.with("turn", 0) }

  run oldReleaseTest = start("broken", "").then(tick(1)).then(tick(1)).then(tick(1)).then(tick(1))
    .expect(s.timers == Map("added" -> "waiting", "kept" -> "fired"))
    .then(cancel).expect(safety and s.timers.get("added") == "canceled")
  run bothReleasesTest = start("flooded", "").then(tick(1)).then(deploy).then(tick(2)).then(tick(3))
    .expect(s.timers.get("added") == "firing").then(tick(2))
    .expect(safety and s.timers.get("added") == "fired")

  // Until a process that has the command runs, a cancellation still stops it.
  val safety = s.timers.get("added").in(Set("firing", "fired")) implies s.up
  val noWitness = not(s.earlier == "broken" and s.timers == Map("added" -> "fired", "kept" -> "fired"))
  // Every scheduler that runs keeps getting turns.
  temporal fair = always(eventually(s.turn == 0)) and always(eventually(s.turn == 1))
    and always(eventually(s.turn == 2 or not(s.up))) and always(eventually(s.turn == 3 or not(s.up)))
  // What a running release can run does not wait for good.
  temporal progress = fair implies eventually(always(
    s.timers.get("kept") == "fired" and (s.up implies not(open("added")))))
}
