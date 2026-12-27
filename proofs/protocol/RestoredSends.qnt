// A send that a restore puts back from the ledger into a backup without it, and how
// long the Cell keeps it. "B" is in the backup, unless it is new, and has or had the
// handler. "C" is registered after the restore and handles the event from the
// beginning. In the time that was lost, either one may have sent.
module RestoredSends {
  pure val fault = "normal"
  type State = { sender: str, owner: str, former: Set[str], passed: Set[str],
    waits: bool, before: Set[str], kept: bool, came: bool, served: bool, twice: bool }
  var s: State
  var restored: bool
  // The Cell removes nothing that it recorded itself, unless it has a retention.
  var retention: bool
  // Those that the purge waits for.
  def holders(x) = x.former.union(if (x.owner == "none") Set() else Set(x.owner))
  action init = {
    nondet sender = Set("B", "C").oneOf()
    nondet owner = Set("B", "none").oneOf()
    nondet former = Set(Set(), Set("B")).oneOf()
    nondet passed = Set(Set(), Set("B")).oneOf()
    nondet collects = Set(true, false).oneOf()
    val b = { sender: sender, owner: owner, former: former, passed: passed, waits: false,
      before: Set(), kept: false, came: false, served: false, twice: false }
    all {
      not(owner == "B" and former.contains("B")),
      // One that the backup does not know has passed nothing there and sent nothing.
      holders(b) == Set() implies passed == Set() and sender == "C",
      s' = b, restored' = false, retention' = collects
    }
  }
  // Nothing runs before it.
  action restore = {
    val rule = if (fault == "behind") s.sender == "C" and holders(s).forall(h => s.passed.contains(h))
      else s.sender == "C"
    s' = { ...s, kept: true,
      waits: if (fault == "never") false else if (fault == "always") true else rule,
      before: if (fault == "owner") (if (s.owner == "none") Set() else Set(s.owner)) else holders(s) }
  }
  val releasable = holders(s).exists(h => not(s.before.contains(h)))
  val done = holders(s).forall(h => s.passed.contains(h))
  action live = any {
    // The owner handles the event. Without the record it sends once more. An Action
    // that starts from the beginning after another one was served, or after the one
    // that sent has passed the event, does that in any Cell once the retention is over.
    all { s.owner != "none", not(s.passed.contains(s.owner)),
      s' = { ...s, passed: s.passed.union(Set(s.owner)),
        served: s.served or s.kept, twice: s.twice or not(s.kept) and not(s.served) and not(s.passed.contains(s.sender)) } },
    // Without the handler it passes the event all the same, and reads no record.
    s' = { ...s, passed: s.passed.union(s.former) },
    // A release leaves the handler out, brings it back or gives it to the new Action.
    all { s.owner != "none", s' = { ...s, owner: "none", former: s.former.union(Set(s.owner)) } },
    all { s.owner == "none", s.former.contains("B"),
      s' = { ...s, owner: "B", former: s.former.exclude(Set("B")) } },
    all { s.owner == "none", not(s.came), s' = { ...s, owner: "C", came: true } },
    all { s.waits, releasable, s' = { ...s, waits: false } },
    all { s.kept, not(s.waits), done, retention or fault == "forgets", s' = { ...s, kept: false } },
    s' = s
  }
  action step = all { if (restored) live else restore, restored' = true, retention' = retention }
  val once = not(s.twice)
  // It goes when the one that sent will not ask any more.
  val goes = restored and s.passed.contains(s.sender) and done implies not(s.waits) or releasable
  val permanent = restored and not(retention) implies s.kept
  // The fault shows that it does go.
  val gone = fault == "gone" implies not(restored) or s.kept
  val safety = once and goes and permanent and gone
}
