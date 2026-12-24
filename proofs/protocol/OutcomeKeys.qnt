// A proposal is about to commit on one stream. A lookup of an expired
// request either finds its retained decision or fences its command ID.
// No other transaction changes the stream between these two operations.
module OutcomeKeys {
  pure val fault = "normal"

  type State = {
    same: bool, retained: bool, expired: bool, asked: bool, fenced: bool, result: str
  }
  var s: State

  action init = {
    nondet same = Set(false, true).oneOf()
    nondet retained = Set(false, true).oneOf()
    s' = { same: same, retained: retained, expired: false, asked: false, fenced: false, result: "pending" }
  }

  action lookup = all {
    not(s.asked),
    val blocks = if (fault == "head") true else s.same and fault != "missing"
    s' = { ...s, asked: true, expired: not(s.retained) and not(s.same and s.result == "committed"), fenced: not(s.retained) and s.result == "pending" and blocks }
  }

  action finish = all {
    s.result == "pending",
    val replay = s.same and s.retained and fault != "replace"
    val result = if (replay) "replayed" else if (s.fenced) "aborted" else "committed"
    s' = { ...s, result: result }
  }

  action step = any { lookup, finish, s' = s }
  val final = (s.same and s.expired) implies s.result != "committed"
  val independent = not(s.same) implies s.result != "aborted"
  val retained = (s.same and s.retained) implies s.result != "committed"
  val safety = final and independent and retained
}
