// An Action begins to record its work after it has sent. The Cell knows how
// many attempts it made, but the ledger never saw them start. A later delivery
// reads the decision again and copies it.
module WorkAdoption {
  pure val fault = "normal"
  type State = {
    adopted: bool, attempt: int, decided: bool,
    first: int, starts: int, answer: int,
    crossed: bool, invented: bool, vanished: bool
  }
  var s: State
  action init = s' = {
    adopted: false, attempt: 0, decided: false,
    first: 0, starts: 0, answer: 0,
    crossed: false, invented: false, vanished: false
  }

  // The Cell counts an attempt. With a ledger the next one waits for its copy.
  action begin = all {
    not(s.decided), s.attempt < 3, not(s.adopted) or s.starts == s.attempt,
    s' = { ...s, attempt: s.attempt + 1 }
  }
  action copy = all {
    s.adopted, not(s.decided), s.starts < s.attempt,
    s' = { ...s, starts: s.attempt, first: if (s.first == 0) s.attempt else s.first }
  }
  // A lookup can find the decision before the last start is copied.
  action decide = all {
    s.attempt > 0, not(s.decided), not(s.adopted) or s.starts > 0,
    s' = { ...s, decided: true }
  }
  action adopt = all {
    not(s.adopted), s.attempt == 0 or s.decided or fault == "open",
    s' = { ...s, adopted: true, crossed: s.attempt > 0 and not(s.decided) }
  }
  action read = all {
    s.adopted, s.decided, s.answer == 0,
    if (fault == "invent" and s.starts == 0)
      s' = { ...s, answer: s.attempt, first: 1, starts: s.attempt, invented: true }
    else s' = { ...s, answer: s.attempt }
  }
  action damage = all {
    s.first == 1, s.starts > 1, s.answer == 0,
    s' = { ...s, first: 2, vanished: true }
  }
  action step = any { begin, copy, decide, adopt, read, damage, s' = s }

  // A decision is evidence by itself. An open history needs its first start.
  val accepted = if (s.answer > 0) and {
      s.starts == 0 or s.answer <= s.starts + 1,
      fault != "strict" or (s.first == 1 and s.starts == s.answer)
    } else (s.starts == 0 or s.first == 1 or fault == "loose")
  val settled = not(s.crossed)
  val honest = not(s.invented)
  val readable = s.adopted and not(s.vanished) implies accepted
  val strict = s.vanished and s.answer == 0 implies not(accepted)
  val safety = settled and honest and readable and strict
}
