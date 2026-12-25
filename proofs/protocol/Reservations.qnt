// An operator reserves the right to rule out one update of a tracked View,
// writes the omission into the application's database and releases the
// reservation. The requests to the Cell can arrive late, again and in another
// order. Meanwhile the View can move to another generation, and an Action that
// needs the public generation can start before or after the event.
//
// The model has one operator at a time and one event. Applied has the race of
// the omission with the update, and Switches the steps of a switch.
module Reservations {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type State = {
    // What the Cell keeps under the operation ID.
    stage: str,
    switching: bool,
    switches: int,
    // The Action has not started, still needs the evidence of the event, or is
    // done with it.
    dependent: str,
    // Requests stay under way for good.
    sent: Set[str],
    // The operator learned that the reservation is held, or gave up.
    held: bool,
    quit: bool,
    // The application's database.
    omitted: bool,
    // What the invariants remember.
    ends: Set[str],
    reopened: bool
  }
  var s: State

  action init = s' = {
    stage: "none", switching: false, switches: 0, dependent: "absent", sent: Set(),
    held: false, quit: false, omitted: false, ends: Set(), reopened: false
  }

  val ended = s.stage == "completed" or s.stage == "aborted"

  // The operator sends a request again until it has the answer.
  action send = any {
    s' = { ...s, sent: s.sent.union(Set("reserve")) },
    all { s.omitted, s' = { ...s, sent: s.sent.union(Set("complete")) } },
    // Only an operator that has not omitted and never will gives up.
    all { not(s.omitted), s' = { ...s, sent: s.sent.union(Set("abort")), quit: true } }
  }

  action reserve = all {
    "reserve".in(s.sent),
    s.stage == "none" or ended and fault == "again",
    not(s.switching) or fault == "during",
    s.dependent != "waits" or fault == "unasked",
    s' = { ...s, stage: "reserved", reopened: s.reopened or ended }
  }

  // The answer to any of the requests names the stage.
  action learn = all {
    s.stage == "reserved",
    s' = { ...s, held: true }
  }

  action omit = all {
    s.held,
    not(s.quit),
    s' = { ...s, omitted: true }
  }

  // An abort can arrive before the reservation that it ends.
  action release(last) = all {
    (if (last == "completed") "complete" else "abort").in(s.sent),
    s.stage == "reserved" or s.stage == "none" and last == "aborted",
    s' = { ...s, stage: last, ends: s.ends.union(Set(last)) }
  }

  // The switch waits for the end of the omission. Its end is one step here.
  action begin = all {
    not(s.switching),
    s.switches < 1,
    s.stage != "reserved" or fault == "beside",
    s' = { ...s, switching: true, switches: s.switches + 1 }
  }

  action finish = all {
    s.switching,
    s' = { ...s, switching: false }
  }

  // An Action that starts before the event needs its evidence.
  action start = all {
    s.dependent == "absent",
    s.stage != "reserved" or fault == "depend",
    s.stage != "completed" or fault == "past",
    s' = { ...s, dependent: "waits" }
  }

  action startAfter = all {
    s.dependent == "absent",
    s.stage != "reserved",
    s' = { ...s, dependent: "done" }
  }

  action handle = all {
    s.dependent == "waits",
    not(s.omitted),
    s' = { ...s, dependent: "done" }
  }

  action step = any {
    send,
    reserve,
    learn,
    omit,
    release("completed"),
    release("aborted"),
    begin,
    finish,
    start,
    startAfter,
    handle,
    s' = s
  }

  // An operation ends once, and a late request does not open it again.
  val once = not(s.reopened)
  // Its end says what the application's database has.
  val told = and {
    s.ends.contains("completed") implies s.omitted,
    s.ends.contains("aborted") implies not(s.omitted)
  }
  // The View has no switch and no omission at the same time.
  val alone = not(s.switching and s.stage == "reserved")
  // No Action waits for evidence that never comes.
  val needed = not(s.omitted and s.dependent == "waits")
  val safety = once and told and alone and needed
}
