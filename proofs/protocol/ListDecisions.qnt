// A command decides on the rows that two indexes have under one value each: an
// enrolment needs a free place in its course and one with its student. Three
// releases run at once in any mixture. The first makes rows of version 1, the
// second of both versions, and the third of version 2 only. Each decides on any
// version whose rows it makes. Nothing says which version is the one to decide on.
//
// The Cell accepts a decision only if the rows of that version are all there,
// none is outdated and both values have the rows that the command has read.
// Both versions put a stream under the same values here. When the application
// changes that, each decision keeps to the version that it has read.
module ListDecisions {
  pure val fault = "normal"

  pure val streams = Set(1, 2)
  pure val versions = Set(1, 2)
  pure val releases = Set(1, 2, 3)
  pure val none = { course: 0, student: 0 }
  pure val places = tuples(Set(1, 2), Set(1, 2)).map(p => { course: p._1, student: p._2 })

  type Place = { course: int, student: int }
  // What a command has read. Version 0 is no command. It is always the command of
  // stream 1 for the first place, because other names change nothing.
  type Read = { version: int, course: Set[int], student: Set[int] }
  pure val idle: Read = { version: 0, course: Set(), student: Set() }
  pure val asked = { course: 1, student: 1 }

  // The place of each stream by its events.
  var now: int -> Place
  var rows: int -> int -> Place
  var marks: int -> Set[int]
  // The streams that the fill of a version has not reached.
  var missing: int -> Set[int]
  // The versions that the contract has.
  var kept: Set[int]
  var read: Read
  // Whether every recorded rejection had its reason when it was recorded.
  var right: bool
  // The versions whose rows a release has not made for an event that it stored,
  // since the last time that all of them were made.
  var lacking: Set[int]

  // A release makes the rows of a version only if they are exactly the ones that
  // the release of that version makes. Anything else is the fault "silent".
  pure def makes(release: int): Set[int] = if (release == 1) Set(1) else if (release == 2) Set(1, 2) else Set(2)

  pure def course(table: int -> Place, c: int): Set[int] = streams.filter(s => table.get(s).course == c)
  pure def student(table: int -> Place, n: int): Set[int] = streams.filter(s => table.get(s).student == n)

  action init = all {
    now' = streams.mapBy(_ => none),
    rows' = versions.mapBy(_ => streams.mapBy(_ => none)),
    marks' = versions.mapBy(_ => Set()),
    missing' = Map(1 -> Set(), 2 -> streams),
    kept' = versions, read' = idle, right' = true, lacking' = Set(),
  }

  // keep stores an event with the rows of the release, and marks the others.
  action keep(release: int, s: int, place: Place): bool = all {
    now' = now.set(s, place),
    rows' = versions.mapBy(v => if (kept.contains(v) and makes(release).contains(v)) rows.get(v).set(s, place) else rows.get(v)),
    marks' = versions.mapBy(v =>
      if (not(kept.contains(v)) or fault == "silent") marks.get(v)
      else if (makes(release).contains(v) and (fault != "marked" or v == 1)) marks.get(v)
      else marks.get(v).union(Set(s))),
    lacking' = lacking.union(kept.exclude(makes(release))),
    missing' = missing, kept' = kept,
  }

  def ready(v: int): bool = kept.contains(v) and missing.get(v) == Set()

  // take reads the rows for a decision, which repairs the outdated ones first.
  action take(v: int): bool = all {
    read == idle, now.get(1) == none,
    ready(v) or fault == "unready",
    marks.get(v) == Set() or fault == "unmarked",
    read' = { version: v, course: course(rows.get(v), asked.course), student: student(rows.get(v), asked.student) },
    now' = now, rows' = rows, marks' = marks, missing' = missing, kept' = kept, right' = right, lacking' = lacking,
  }

  pure def same(was: Set[int], is: Set[int]): bool =
    if (fault == "phantom") was.subseteq(is) else was == is

  def current: bool = all {
    ready(read.version) or fault == "unready",
    marks.get(read.version) == Set() or fault == "unmarked",
    same(read.course, course(rows.get(read.version), asked.course)),
    fault == "half" or same(read.student, student(rows.get(read.version), asked.student)),
  }

  // decide records what the handler makes of the rows. The version of its own
  // stream is checked as well.
  action decide(release: int): bool = all {
    read != idle, makes(release).contains(read.version), now.get(1) == none,
    current or (fault == "rejection" and (read.course != Set() or read.student != Set())),
    if (read.course == Set() and read.student == Set()) all {
      keep(release, 1, asked), right' = right,
    } else all {
      right' = (right and (course(now, asked.course) != Set() or student(now, asked.student) != Set())),
      now' = now, rows' = rows, marks' = marks, missing' = missing, kept' = kept, lacking' = lacking,
    },
    read' = idle,
  }

  action again = all {
    read != idle, not(current) or now.get(1) != none,
    read' = idle,
    now' = now, rows' = rows, marks' = marks, missing' = missing, kept' = kept, right' = right, lacking' = lacking,
  }

  // Another command decides at one moment, while this one is under way.
  action other(release: int, v: int, s: int, place: Place): bool = all {
    makes(release).contains(v), now.get(s) == none, ready(v), marks.get(v) == Set(),
    course(rows.get(v), place.course) == Set(), student(rows.get(v), place.student) == Set(),
    keep(release, s, place), read' = read, right' = right,
  }

  // A command that decides on no list gives up a place.
  action leave(release: int, s: int): bool = all {
    now.get(s) != none, keep(release, s, none), read' = read, right' = right,
  }

  // The fill, or a repair, stores the row of the latest event.
  action make(v: int, s: int): bool = all {
    kept.contains(v), missing.get(v).union(marks.get(v)).contains(s),
    rows' = rows.set(v, rows.get(v).set(s, now.get(s))),
    marks' = marks.set(v, marks.get(v).exclude(Set(s))),
    missing' = missing.set(v, missing.get(v).exclude(Set(s))),
    lacking' = if (marks.get(v).exclude(Set(s)) == Set()) lacking.exclude(Set(v)) else lacking,
    now' = now, kept' = kept, read' = read, right' = right,
  }

  // The version goes, whoever still uses it, and its release registers it again.
  action retire(v: int): bool = all {
    kept.contains(v), kept' = kept.exclude(Set(v)),
    rows' = rows.set(v, streams.mapBy(_ => none)), marks' = marks.set(v, Set()), missing' = missing.set(v, streams),
    now' = now, read' = read, right' = right, lacking' = lacking.exclude(Set(v)),
  }

  action register(v: int): bool = all {
    not(kept.contains(v)), kept' = kept.union(Set(v)),
    now' = now, rows' = rows, marks' = marks, missing' = missing, read' = read, right' = right, lacking' = lacking,
  }

  action step = any {
    again,
    { nondet v = versions.oneOf() any { take(v), retire(v), register(v) } },
    { nondet s = streams.oneOf() any {
      { nondet v = versions.oneOf() make(v, s) },
      { nondet release = releases.oneOf() any {
        decide(release), leave(release, s),
        { nondet v = versions.oneOf() { nondet place = places.oneOf() other(release, v, s, place) } },
      } },
    } },
    all { now' = now, rows' = rows, marks' = marks, missing' = missing, kept' = kept, read' = read, right' = right, lacking' = lacking },
  }

  // No course and no student has more than one place.
  val held = Set(1, 2).forall(c => course(now, c).size() <= 1 and student(now, c).size() <= 1)
  val reasoned = right
  // Only a release that does not make the rows of a version leaves some of them
  // outdated. Commands on other values therefore do not hold up a decision on a
  // version that all running releases make: the first one while the former
  // release runs, and the second one once the release after it does.
  val undisturbed = versions.forall(v => lacking.contains(v) or marks.get(v) == Set())
  val safety = held and reasoned and undisturbed
}
