// A single shard, two View generations.
// A dependent prefix of one or two orders, followed by unrelated writes
// and finally a new dependent order. Both Views can build all entries.
// The current operation is B. Operation A already released a previous cap,
// but its reply was lost and the request may still be in flight.
module Cutover {
  type State = {
    cell: str, operation: int, app: str, tail: int, debt: int, finished: int,
    checked: bool, lost: bool, d: int, c: int, old: int, fresh: int,
    pointer: int, cap: bool, routed: bool, fault: str
  }
  var s: State
  pure def initial(f) = {
    cell: "open", operation: 1, app: "open", tail: 1, debt: 1, finished: 0,
    checked: false, lost: false, d: 0, c: 0, old: 0, fresh: 0,
    pointer: 1, cap: false, routed: false, fault: f
  }
  action init = s' = initial("ok")
  action initFaultAck = s' = initial("checkedOnly")
  action initFaultClose = s' = initial("lateIssuer")
  action initFaultRelease = s' = initial("releaseA")
  action initFaultPublish = s' = initial("race")
  action initFaultCap = s' = initial("cap")
  action initFaultResume = s' = initial("guessAbort")

  // Complete any in-flight issuer before D, or reject it.
  action issue = all {
    s.tail == 1, s.cell == "open" or (s.cell == "catch" and s.fault == "lateIssuer"),
    s' = s.with("tail", 2).with("debt", 2)
  }
  action close = all {
    s.cell == "open", s' = s.with("cell", "closed").with("d", s.tail).with("operation", s.operation + 1)
  }
  action unrelated = all {
    s.cell.in(Set("closed", "catch")), s.tail < 3,
    s' = s.with("tail", s.tail + 1)
  }
  // Issuance is closed. Outstanding View grants have drained or expired.
  action capture = all {
    s.cell == "closed",
    s' = s.with("cell", "catch").with("c", s.tail).with("cap", true)
  }
  action retryA = all {
    s.operation == 1 or s.fault == "releaseA", s' = s.with("cap", false)
  }
  val limit = if (s.cap and s.fault != "cap") s.c else s.tail
  action buildOld = all {
    s.app.in(Set("open", "aborted")), s.old < limit,
    s' = s.with("old", s.old + 1)
  }
  action buildNew = all {
    s.app == "open" or s.cell == "v2", s.fresh < limit,
    s' = s.with("fresh", s.fresh + 1)
  }
  // Receipt and public pointer checked together. A separate Cell Ack
  // can be lost even after all handler work has succeeded.
  action observe = all {
    s.finished < s.debt, s.old > s.finished, s.pointer == 1,
    s' = s.with("checked", true)
  }
  action loseAck = all {
    s.checked, s' = s.with("checked", false).with("lost", true)
  }
  action ack = all {
    s.checked, s' = s.with("checked", false).with("finished", s.finished + 1)
  }
  action freeze = all {
    s.cell == "catch", s.app == "open", s.old == s.c, s.fresh == s.c,
    s.finished == s.d or (s.fault == "checkedOnly" and s.checked and s.finished + 1 == s.d),
    s' = s.with("app", "frozen")
  }
  // Either result can be read again by B after a lost response.
  action publish = all {
    s.app == "frozen", s.pointer == 1,
    s' = s.with("pointer", 2).with("app", "published")
  }
  action abort = all {
    s.app == "frozen" or (s.app == "published" and s.fault == "race"),
    s' = s.with("app", "aborted")
  }
  action resumeV1 = all {
    s.cell == "catch",
    s.app == "aborted" or (s.app == "published" and s.fault == "guessAbort"),
    s' = s.with("cell", "v1").with("cap", false)
  }
  action resumeV2 = all {
    s.cell == "catch", s.app == "published",
    s' = s.with("cell", "v2").with("cap", false)
  }
  action issueV2 = all {
    s.cell == "v2", not(s.routed),
    s' = s.with("tail", s.tail + 1).with("routed", true)
  }
  action step = any {
    issue, close, unrelated, capture, retryA, buildOld, buildNew,
    observe, loseAck, ack, freeze, publish, abort, resumeV1, resumeV2,
    issueV2, s' = s
  }
  val safety = and {
    (s.cell != "open") implies s.debt == s.d,
    (s.cell == "catch") implies (s.cap and s.d <= s.c and s.old <= s.c and s.fresh <= s.c),
    (s.pointer == 2) implies and {
      s.app == "published", s.old == s.c, s.fresh >= s.c, s.finished == s.debt
    },
    (s.cell == "v1") implies s.pointer == 1,
    (s.cell == "v2" or s.routed) implies s.pointer == 2,
    s.finished <= s.debt, s.finished <= s.old
  }
  val noWitness = not(s.routed and s.lost and s.d < s.c and s.c < 3
                     and s.tail == 4 and s.fresh == 4)
}
