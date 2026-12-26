// A new release stores a kind of event, Y, that the old one does not know. Both run.
// A state without Y is not what the stream has come to, so the old release may not
// decide on it. It may if the contract says that Y does not matter to a release that
// does not know it.
//
// A command decides on the state of its stream, or on the rows of a list, where
// another stream can have Y. The old release sees Y in a history that it reads. It
// cannot see it in a row, and no row tells of a stream that Y has brought under a
// value. So the contract says whether Y was ever stored. The command that is to store
// the first one changes that before. A decision commits only under the contract that
// it was made under.
//
// The new release has its own rows. It does not decide on the ones without Y.
//
// A snapshot of a state without Y is neither stored nor used, also when Y does not
// matter: the new release has the same version of the state, and knows Y.
module UnknownEvents {
  pure val fault = "normal"
  pure val last = 3

  pure val releases = Set("old", "new")
  // blind tells that a state or row leaves a Y out. version is that of the contract.
  type Attempt = { on: str, height: int, blind: bool, version: int }
  pure val idle: Attempt = { on: "", height: 0, blind: false, version: 0 }

  // Whether Y does not matter to a release that does not know it.
  var ignorable: bool
  // Y in the contract: absent, unused or used.
  var kind: str
  var version: int
  // The stream of the commands, and whether another stream has Y.
  var height: int
  var hasY: bool
  var otherY: bool
  var snapshot: { height: int, blind: bool }
  var attempts: str -> Attempt
  // History for the invariants. No step reads it to decide anything.
  var wrong: bool
  var spoiled: bool
  var hasty: bool

  action init = {
    nondet harmless = Set(true, false).oneOf()
    // An earlier process can have left a snapshot without Y.
    nondet left = Set(true, false).oneOf()
    all {
      ignorable' = harmless,
      kind' = if (left) "used" else "absent", version' = 1,
      height' = if (left) 1 else 0, hasY' = left, otherY' = false,
      snapshot' = { height: if (left) 1 else 0, blind: left },
      attempts' = releases.mapBy(_ => idle), wrong' = false, spoiled' = false, hasty' = false,
    }
  }

  action keepContract = all { ignorable' = ignorable, kind' = kind, version' = version }
  action keepStreams = all { height' = height, hasY' = hasY, otherY' = otherY, snapshot' = snapshot }
  action keepHistory = all { wrong' = wrong, spoiled' = spoiled, hasty' = hasty }

  // The first process of the new release starts.
  action register = all {
    kind == "absent", kind' = "unused", version' = version + 1, ignorable' = ignorable,
    attempts' = attempts, keepStreams, keepHistory,
  }
  // A command of the new release is about to store Y.
  action open = all {
    kind == "unused", kind' = "used", version' = version + 1, ignorable' = ignorable,
    attempts' = attempts, keepStreams, keepHistory,
  }
  val storable = kind == "used" or (fault == "unopened" and kind == "unused")
  action storeOther = all {
    storable, otherY' = true, height' = height, hasY' = hasY, snapshot' = snapshot,
    attempts' = attempts, keepContract, keepHistory,
  }

  action begin(release: str, on: str, fromSnapshot: bool): bool = {
    val left = if (fromSnapshot) snapshot.blind or (release == "old" and hasY) else release == "old" and hasY
    val refused = release == "old" and not(ignorable) and
      (if (on == "state") hasY and fault != "blind"
       else (kind == "used" and fault != "rows") or (kind == "unused" and fault == "registered"))
    all {
      attempts.get(release) == idle, height < last,
      fromSnapshot implies (on == "state" and snapshot.height > 0 and (not(snapshot.blind) or fault == "reused")),
      attempts' = if (refused) attempts else attempts.set(release,
        { on: on, height: height, blind: on == "state" and left, version: version }),
      wrong' = wrong, spoiled' = spoiled,
      hasty' = (hasty or (refused and kind != "used")),
      keepContract, keepStreams,
    }
  }

  // The Cell compares the version of the stream and of the contract, and the rows.
  // The rows of the old release do not change by Y.
  action commit(release: str, y: bool, snapshots: bool): bool = {
    val a = attempts.get(release)
    val fresh = a.height == height and (a.version == version or fault == "unversioned")
    val rowsWithout = a.on == "rows" and otherY and (release == "old" or fault == "shared")
    val state = a.blind or (a.on == "rows" and release == "old" and hasY)
    all {
      a != idle,
      y implies (release == "new" and storable),
      attempts' = attempts.set(release, idle),
      if (not(fresh)) all { keepStreams, keepHistory }
      else all {
        height' = height + 1, hasY' = (hasY or y), otherY' = otherY,
        wrong' = (wrong or ((a.blind or rowsWithout) and (release == "new" or not(ignorable)))),
        snapshot' = if (snapshots and (not(state) or fault == "kept")) { height: height + 1, blind: state } else snapshot,
        spoiled' = (spoiled or (snapshots and state and fault == "kept")),
        hasty' = hasty,
      },
      keepContract,
    }
  }

  action step = any {
    register, open, storeOther,
    { nondet release = releases.oneOf() any {
      { nondet on = Set("state", "rows").oneOf() nondet from = Set(true, false).oneOf() begin(release, on, from) },
      { nondet y = Set(true, false).oneOf() nondet snapshots = Set(true, false).oneOf() commit(release, y, snapshots) },
    } },
    all { attempts' = attempts, keepContract, keepStreams, keepHistory },
  }

  // No decision leaves out an event that matters to it.
  val informed = not(wrong)
  // No release stores a snapshot of a state without an event.
  val clean = not(spoiled)
  // Nothing is refused before Y is about to be stored, so a release that only reads Y
  // can run beside the old one.
  val calm = not(hasty)
  val safety = informed and clean and calm
}
