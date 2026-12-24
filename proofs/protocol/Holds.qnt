// Subscribers register in a Cell that is restored up to two times and gets new
// epochs in place. After either each one must wait until an operator resumes it, whatever its name is:
// it can have sent something that the restored Cell does not know. Two names are
// enough for one of the backup and one that is new, renamed or a copy.
//
// Restore has the log and the processes. Here a restore and Isolate are at one
// moment each, and nothing writes between them.
module Holds {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  // A lane or a marker is "none", "paused" or "runs". Registration makes the
  // lane. A pause, a resume and a new handler version write the marker. An
  // operator can clear the lane and leave the marker.
  type Storage = { lane: str -> str, marker: str -> str, restored: bool }
  type State = {
    now: Storage,
    phase: str,
    // The rest lies outside the storage. The operator has said "run" or "stop"
    // about a name since the last Isolate, or "none".
    backup: Storage,
    restores: int,
    said: str -> str
  }
  var s: State

  pure val names = Set("a", "b")
  pure val nothing = names.mapBy(_ => "none")
  pure val empty: Storage = { lane: nothing, marker: nothing, restored: false }

  action init = s' = { now: empty, phase: "open", backup: empty, restores: 0, said: nothing }

  // A lane takes the pause from the marker. Without one, it is paused only in a
  // Cell that was ever restored.
  def unmarked: str =
    if (fault == "strict" or s.now.restored and fault != "default") "paused" else "runs"
  def first(n: str): str = {
    val marker = s.now.marker.get(n)
    if (marker == "none" or fault == "clear") unmarked else marker
  }

  action register(n) = all {
    s.phase == "open",
    s.now.lane.get(n) == "none",
    s' = { ...s, now: { ...s.now, lane: s.now.lane.set(n, first(n)) } }
  }

  // A copy starts at the position of another subscriber, not with its pause.
  action copy(n, from) = all {
    s.phase == "open",
    s.now.lane.get(n) == "none",
    s.now.lane.get(from) != "none",
    s' = { ...s, now: { ...s.now, lane: s.now.lane.set(n, if (fault == "copy") s.now.lane.get(from) else first(n)) } }
  }

  // The operator can also name a subscriber before its first registration.
  action tell(n, word) = {
    val state = if (word == "run") "runs" else "paused"
    all {
      s.phase == "open",
      s' = { ...s,
        now: { ...s.now, lane: s.now.lane.set(n, state), marker: s.now.marker.set(n, state) },
        said: s.said.set(n, word) }
    }
  }

  action upgrade(n) = all {
    s.phase == "open",
    s.now.lane.get(n) != "none",
    s' = { ...s, now: { ...s.now, marker: s.now.marker.set(n, s.now.lane.get(n)) } }
  }

  action clear(n) = all {
    s.phase == "open",
    s' = { ...s, now: { ...s.now, lane: s.now.lane.set(n, "none") } }
  }

  action save = all {
    s.phase == "open",
    s' = { ...s, backup: s.now }
  }

  action restore = all {
    s.restores < 2,
    s' = { ...s, now: s.backup, phase: "restored", restores: s.restores + 1, said: nothing }
  }

  // Isolate pauses every name that has a lane or a marker.
  def hold(n: str): Storage = {
    val known = s.now.lane.get(n) != "none" or s.now.marker.get(n) != "none" and fault != "unlisted"
    { ...s.now,
      lane: if (s.now.lane.get(n) == "none") s.now.lane else s.now.lane.set(n, "paused"),
      marker: if (known) s.now.marker.set(n, "paused") else s.now.marker }
  }

  // It also works in place, when an operator does not trust an open database or
  // the answers about an isolated one. Then nothing that was said before counts.
  // The fault takes the pauses of a Cell that was restored before for granted.
  action isolate = {
    val held = s.phase == "restored" or fault != "inplace" or not(s.now.restored)
    all {
      s.phase.in(Set("restored", "open", "isolated")),
      s' = { ...s, phase: "isolated", said: nothing, now: {
        lane: if (held) names.mapBy(n => hold(n).lane.get(n)) else s.now.lane,
        marker: if (held) names.mapBy(n => hold(n).marker.get(n)) else s.now.marker,
        restored: true } }
    }
  }

  // The fault lets a slow call go on after the operator opened the Cell.
  action late(n) = all {
    fault == "late",
    s.phase == "open",
    s.now.restored,
    s' = { ...s, now: hold(n) }
  }

  action open = all {
    s.phase == "isolated",
    s' = { ...s, phase: "open" }
  }

  action step = {
    nondet n = names.oneOf()
    nondet from = names.oneOf()
    nondet word = Set("run", "stop").oneOf()
    any {
      register(n),
      copy(n, from),
      tell(n, word),
      upgrade(n),
      clear(n),
      save,
      restore,
      isolate,
      late(n),
      open,
      s' = s
    }
  }

  def must(n: str): str =
    if (s.said.get(n) == "none") (if (s.now.restored) "paused" else "runs")
    else if (s.said.get(n) == "run") "runs" else "paused"
  // No subscriber gets an event that its operator has not allowed.
  val held = s.phase == "open" implies names.forall(n =>
    s.now.lane.get(n) == "runs" implies must(n) == "runs")
  // One that is allowed goes on, also after its lane was cleared. A Cell that was
  // never restored allows every new name.
  val going = s.phase == "open" implies names.forall(n =>
    s.now.lane.get(n) == "paused" implies must(n) == "paused")
  val safety = held and going
}
