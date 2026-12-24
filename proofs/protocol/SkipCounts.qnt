// Two events of one shard, each with one decision at most. A failed event
// can move to its parked stream with its mark. The count of operator skips
// changes in the transaction that accepts an acknowledgement. Deletion,
// restore and copies of a subscriber are outside this model.
module SkipCounts {
  pure val fault = "normal"
  pure val events = Set(1, 2)
  type State = {
    marks: int -> str, passed: int, held: int, grant: bool, last: Set[int],
    count: int
  }
  var s: State

  pure def operator(marks: int -> str, those: Set[int]): int =
    those.filter(e => marks.get(e) == "operator" or
      fault == "kind" and marks.get(e) == "automatic").size()

  action init = s' = { marks: events.mapBy(_ => "none"), passed: 0, held: 0,
    grant: false, last: Set(), count: 0 }

  action decide = {
    nondet e = events.oneOf()
    nondet kind = Set("operator", "automatic", "applied").oneOf()
    all {
      s.marks.get(e) == "none", e > s.passed or e == s.held,
      s' = { ...s, marks: s.marks.set(e, kind), grant: false,
        count: if (fault == "request" and kind == "operator") s.count + 1
          else s.count },
    }
  }
  action pull = all { not(s.grant), s' = { ...s, grant: true } }
  // The checkpoint moves through the event end. One of them can stay unread in
  // its parked stream and keeps its mark there.
  action ack = {
    nondet end = events.oneOf()
    nondet park = events.union(Set(0)).oneOf()
    val moved = events.filter(e => e > s.passed and e <= end)
    val done = if (fault == "parked") moved else moved.exclude(Set(park))
    all {
      s.grant, end > s.passed, park == 0 or s.held == 0 and moved.contains(park),
      s' = { ...s, passed: end, held: if (park == 0) s.held else park,
        grant: false, last: done,
        count: s.count + (if (fault == "request") 0 else operator(s.marks, done)) },
    }
  }
  action catchUp = all {
    s.grant, s.held > 0,
    s' = { ...s, held: 0, grant: false, last: Set(s.held),
      count: s.count + (if (fault == "request") 0 else operator(s.marks, Set(s.held))) },
  }
  // The worker lost the reply and sends the same acknowledgement again.
  action resend = all {
    s.last != Set(),
    s' = { ...s, last: Set(),
      count: if (fault == "resend") s.count + operator(s.marks, s.last) else s.count },
  }
  action step = any { decide, pull, ack, catchUp, resend, s' = s }

  val counted = s.count == events.filter(e =>
    e <= s.passed and e != s.held and s.marks.get(e) == "operator").size()
  val safety = counted
}
