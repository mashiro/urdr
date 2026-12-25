// What the status and the history show of one erasure that a ledger records. An
// answer can get lost, so every request repeats. It can hold the only slot for an
// operation on the contract, next to its entry in the list of erasures. The Cell
// goes back to a backup once, and Reconcile takes the end from the ledger. It can
// stop after each step and run again.
module ErasureProgress {
  pure val fault = "normal"
  type Cell = { stage: str, listed: bool, slot: bool, entries: List[str], asked: Set[str] }
  var cell: Cell
  var backup: Cell
  var ledger: str
  var phase: str // "open", then "saved" with a backup, "isolated" and "resumed".

  pure val empty = { stage: "none", listed: false, slot: false, entries: [], asked: Set() }
  // asked remembers which stages a caller reached in this history.
  pure def reached(c: Cell, stage: str): Cell =
    { ...c, stage: stage, entries: c.entries.append(stage), asked: c.asked.union(Set(stage)) }
  pure def ended(c: Cell, stage: str): Cell =
    { ...c, stage: stage, entries: c.entries.append(stage), slot: false, listed: fault == "release" and c.listed }

  action init = all { cell' = empty, backup' = empty, ledger' = "none", phase' = "open" }
  action keep(c: Cell, l: str): bool = all { cell' = c, ledger' = l, backup' = backup, phase' = phase }

  action request = all {
    phase != "isolated",
    any {
      all { cell.stage == "none", ledger == "none", keep({ ...cell.reached("preparing"), listed: true }, ledger) },
      all { cell.stage == "preparing", ledger == "none", keep(cell, "preparing") },
      // A View has to be rebuilt.
      all { cell.stage == "preparing", not(cell.slot), keep({ ...cell, slot: true }, ledger) },
      all { cell.stage == "preparing", ledger == "preparing", keep(cell.reached("decided"), ledger) },
      all { cell.stage == "decided", keep({ ...cell, slot: false }, ledger) },
      all { cell.stage == "decided", ledger == "preparing", keep(cell, "decided") },
      all { cell.stage == "decided", ledger == "decided", keep(cell.ended("erased"), ledger) },
      all { cell.stage == "preparing", keep(cell.reached("aborting"), ledger) },
      all { cell.stage == "aborting", ledger != "aborted", keep(cell, "aborted") },
      all { cell.stage == "aborting", ledger == "aborted", keep(cell.ended("aborted"), ledger) },
      all { cell.stage != "none", cell.entries.length() < 5,
        keep(if (fault == "repeat") { ...cell, entries: cell.entries.append(cell.stage) } else cell, ledger) },
    }
  }

  action restore = any {
    all { phase == "open", cell' = cell, backup' = cell, ledger' = ledger, phase' = "saved" },
    all { phase == "saved", cell' = backup, backup' = empty, ledger' = ledger, phase' = "isolated" },
  }

  action reconcile = all {
    phase == "isolated",
    any {
      // The storage knows the end, or an operator does.
      all { ledger == "preparing", cell.stage == "decided", keep(cell, "decided") },
      all { ledger == "preparing", cell.stage != "decided",
        nondet end = Set("decided", "aborted").oneOf()
        keep(cell, end) },
      all { ledger == "decided", Set("none", "preparing").contains(cell.stage),
        keep({ ...cell, stage: "decided",
          entries: if (fault == "decision") cell.entries.append("decided") else cell.entries }, ledger) },
      all { ledger == "decided", cell.stage == "decided", keep(cell.ended("erased"), ledger) },
      all { fault == "again", cell.stage == "erased", cell.entries.length() < 5, keep(cell.ended("erased"), ledger) },
      // The storage never had this one, so nothing happened to it here.
      all { ledger == "aborted", cell.stage == "none",
        keep(if (fault == "unknown") cell.ended("aborted") else { ...cell, stage: "aborted" }, ledger) },
      all { ledger == "aborted", Set("preparing", "aborting").contains(cell.stage), keep(cell.ended("aborted"), ledger) },
      all { ledger == "none" or Set("erased", "aborted").contains(cell.stage),
        cell' = cell, backup' = backup, ledger' = ledger, phase' = "resumed" },
    }
  }

  action step = any { request, restore, reconcile, keep(cell, ledger) }

  val lines = (if (cell.listed) 1 else 0) + (if (fault == "slot" and cell.slot) 1 else 0)
  // The status has the operation once while it runs, and not after its end.
  val shown = phase != "isolated" implies
    lines == (if (Set("preparing", "aborting", "decided").contains(cell.stage)) 1 else 0)
  // The history has every stage once.
  val once = cell.entries.indices().forall(i => cell.entries.indices().forall(j => i == j or cell.entries[i] != cell.entries[j]))
  // It has the end, and nothing that did not happen in this Cell.
  val honest = and {
    cell.stage == "erased" implies cell.entries.length() > 0 and cell.entries[cell.entries.length() - 1] == "erased",
    cell.asked.forall(stage => cell.entries.indices().exists(i => cell.entries[i] == stage)),
    cell.entries.indices().forall(i => cell.entries[i] == "erased" or cell.asked.contains(cell.entries[i])
      or cell.entries[i] == "aborted" and cell.asked.contains("preparing")),
  }
  val safety = shown and once and honest
}
