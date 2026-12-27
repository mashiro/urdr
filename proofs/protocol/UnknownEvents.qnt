// A new release stores a kind of event, Y, that the old one does not know. Both run.
// A state without Y is not what the stream has come to, so the old release may not
// decide on it.
//
// The old release sees Y in the history that it reads. When Y comes after that, the
// Cell refuses the decision, because the stream has another version.
//
// The releases have the same version of the state, and share its snapshots. A snapshot
// says which kinds of events it comes from. So the old release sees that one has Y, and
// reads the history instead. The old release can convert the events that it reads
// (Upcast). Y does not get to that function, which could turn it into an event that the
// release knows.
module UnknownEvents {
  pure val fault = "normal"
  pure val last = 3

  pure val releases = Set("old", "new")
  type Attempt = { active: bool, height: int }
  pure val idle: Attempt = { active: false, height: 0 }

  // The stream of the commands.
  var height: int
  var hasY: bool
  // later: the stream has a Y that is not in the snapshot.
  var snapshot: { height: int, hasY: bool, later: bool }
  var attempts: str -> Attempt
  // History for the invariant. No step reads it to decide anything.
  var wrong: bool

  action init = all {
    height' = 0, hasY' = false, snapshot' = { height: 0, hasY: false, later: false },
    attempts' = releases.mapBy(_ => idle), wrong' = false,
  }

  action keepStream = all { height' = height, hasY' = hasY, snapshot' = snapshot }

  action begin(release: str, fromSnapshot: bool): bool = {
    // The old release goes on without a snapshot that has Y.
    val used = fromSnapshot and (release == "new" or not(snapshot.hasY) or fault == "silent")
    val read = if (used) snapshot.later else hasY
    val refused = release == "old" and read and fault != "blind" and fault != "converted"
    all {
      not(attempts.get(release).active), height < last,
      fromSnapshot implies snapshot.height > 0,
      attempts' = if (refused) attempts else attempts.set(release, { active: true, height: height }),
      wrong' = wrong, keepStream,
    }
  }

  // The Cell compares the version of the stream.
  action commit(release: str, y: bool, snapshots: bool): bool = {
    val a = attempts.get(release)
    all {
      a.active,
      y implies release == "new",
      attempts' = attempts.set(release, idle),
      if (a.height != height and fault != "unversioned") all { keepStream, wrong' = wrong }
      else all {
        height' = height + 1, hasY' = (hasY or y),
        // What the state leaves out by the time of the commit counts.
        wrong' = (wrong or (release == "old" and hasY)),
        snapshot' = if (snapshots) { height: height + 1, hasY: hasY or y, later: false } else { ...snapshot, later: snapshot.later or y },
      },
    }
  }

  action step = any {
    { nondet release = releases.oneOf() any {
      { nondet from = Set(true, false).oneOf() begin(release, from) },
      { nondet y = Set(true, false).oneOf() nondet snapshots = Set(true, false).oneOf() commit(release, y, snapshots) },
    } },
    all { attempts' = attempts, wrong' = wrong, keepStream },
  }

  // No decision leaves out an event of its stream.
  val informed = not(wrong)
  val safety = informed
}
