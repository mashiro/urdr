// Both kinds of skip use a ledger named by the contract. A mount or path
// can change after registration, between an identity check and any access.
// Opening a directory pins it for the entire read or write.
module SkipDirectory {
  pure val fault = "normal"
  type State = { stage: int, other: bool, misplaced: bool, missed: bool }
  var s: State
  action init = s' = { stage: 0, other: false, misplaced: false, missed: false }
  action step = any {
    s' = { ...s, other: not(s.other) },
    all { s.stage == 0, not(s.other) or fault == "prepare",
      s' = { ...s, stage: 1, misplaced: s.other } },
    all { s.stage == 1, not(s.other) or fault == "finish",
      s' = { ...s, stage: 2, misplaced: s.misplaced or s.other } },
    all { s.stage == 2, not(s.other) or fault == "scan",
      s' = { ...s, stage: 3, missed: s.other } },
    s' = s
  }
  val written = not(s.misplaced)
  val readBack = not(s.missed)
  val safety = written and readBack
}
