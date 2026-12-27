// What a Cell keeps of a send to another App: a record with the request, and the
// note that no command is decided for the effect. The request goes as soon as
// the decision is recorded. The rest goes after the retention, once the event is
// done. A Cell does not rely on the Action here: an event can count as done while a
// send has no decision, and its record must stay.
module SendRecords {
  pure val fault = "normal"
  type State = { record: str, body: bool, note: bool, old: bool, unused: bool,
    passed: bool, starts: int, lost: bool, removed: bool }
  var s: State
  action init = s' = { record: "none", body: false, note: false, old: false, unused: false,
    passed: false, starts: 0, lost: false, removed: false }
  action step = any {
    // A handler that finds the note without the record, or the reverse, cannot go on.
    all { not(s.passed), s.record == "none", not(s.note), s.starts < 2,
      s' = { ...s, record: "open", body: fault != "early", note: true, starts: s.starts + 1 } },
    all { s.record == "open", s' = { ...s, record: "decided", body: false } },
    all { s.record != "open", s.starts > 0, s' = { ...s, passed: true } },
    s' = { ...s, passed: true },
    all { s.note, s' = { ...s, old: true } },
    all { s.old, s.passed or fault == "hasty", s.record != "open" or fault == "open",
      s' = { ...s, unused: true } },
    all { s.unused, s' = { ...s, unused: false, old: false, removed: true, lost: s.record == "open",
      body: false, record: if (fault == "note") s.record else "none", note: fault == "record" } },
    s' = s
  }
  val askable = s.record == "open" implies s.body
  val once = s.starts <= 1
  val paired = (s.record != "none") == s.note
  val kept = not(s.lost)
  // The fault shows that the record does go in the end.
  val gone = fault == "gone" implies not(s.removed)
  val safety = askable and once and paired and kept and gone
}
