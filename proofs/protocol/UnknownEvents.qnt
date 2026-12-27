// A new release stores a kind of event, Y, that the old one does not know. Both run.
// A state without Y is not what the stream has come to, so the old release may not
// decide on it. It may if the contract says that Y does not matter to a release that
// does not know it.
//
// The old release sees Y in the history that it reads. When Y comes after that, the
// Cell refuses the decision, because the stream has another version.
//
// The releases have the same version of the state, and share its snapshots. One of a
// state without Y says that it leaves Y out, and only the old release uses it. The old
// release can convert the events that it reads (Upcast). Y does not get to that
// function, which could turn it into an event that the release knows.
module UnknownEvents {
  pure val fault = "normal"
  pure val last = 3

  pure val releases = Set("old", "new")
  // blind tells that the state leaves a Y out.
  type Attempt = { active: bool, height: int, blind: bool }
  pure val idle: Attempt = { active: false, height: 0, blind: false }

  // Whether Y does not matter to a release that does not know it.
  var ignorable: bool
  // The stream of the commands.
  var height: int
  var hasY: bool
  // blind: it leaves Y out. labeled: it says so.
  var snapshot: { height: int, blind: bool, labeled: bool }
  var attempts: str -> Attempt
  // History for the invariants. No step reads it to decide anything.
  var wrong: bool
  var spoiled: bool

  action init = {
    nondet harmless = Set(true, false).oneOf()
    // An earlier process can have left a snapshot without Y.
    nondet left = Set(true, false).oneOf()
    all {
      ignorable' = harmless,
      height' = if (left) 1 else 0, hasY' = left,
      snapshot' = { height: if (left) 1 else 0, blind: left, labeled: left },
      attempts' = releases.mapBy(_ => idle), wrong' = false, spoiled' = false,
    }
  }

  action keepStream = all { height' = height, hasY' = hasY, snapshot' = snapshot }
  action keepHistory = all { wrong' = wrong, spoiled' = spoiled }

  action begin(release: str, fromSnapshot: bool): bool = {
    val left = if (fromSnapshot) snapshot.blind or (release == "old" and hasY) else release == "old" and hasY
    val refused = release == "old" and not(ignorable) and hasY and fault != "blind" and fault != "converted"
    all {
      not(attempts.get(release).active), height < last,
      fromSnapshot implies (snapshot.height > 0 and (release == "old" or not(snapshot.labeled) or fault == "reused")),
      attempts' = if (refused) attempts else attempts.set(release, { active: true, height: height, blind: left }),
      ignorable' = ignorable, keepStream, keepHistory,
    }
  }

  // The Cell compares the version of the stream.
  action commit(release: str, y: bool, snapshots: bool): bool = {
    val a = attempts.get(release)
    all {
      a.active,
      y implies release == "new",
      attempts' = attempts.set(release, idle), ignorable' = ignorable,
      if (a.height != height and fault != "unversioned") all { keepStream, keepHistory }
      else all {
        height' = height + 1, hasY' = (hasY or y),
        // What the state leaves out by the time of the commit counts.
        wrong' = (wrong or (a.blind and release == "new") or ((a.blind or (release == "old" and hasY)) and not(ignorable))),
        snapshot' = if (snapshots) { height: height + 1, blind: a.blind, labeled: a.blind and fault != "kept" and fault != "converted" } else snapshot,
        spoiled' = (spoiled or (snapshots and a.blind and (fault == "kept" or fault == "converted"))),
      },
    }
  }

  action step = any {
    { nondet release = releases.oneOf() any {
      { nondet from = Set(true, false).oneOf() begin(release, from) },
      { nondet y = Set(true, false).oneOf() nondet snapshots = Set(true, false).oneOf() commit(release, y, snapshots) },
    } },
    all { attempts' = attempts, ignorable' = ignorable, keepStream, keepHistory },
  }

  // No decision leaves out an event that matters to it.
  val informed = not(wrong)
  // No release stores a snapshot of a state without an event that does not say so.
  val clean = not(spoiled)
  val safety = informed and clean
}
