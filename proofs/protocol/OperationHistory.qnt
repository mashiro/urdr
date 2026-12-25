// The history of one operation of several stages. Two processes with different
// clocks take it through its stages. An answer can get lost, so they repeat
// their requests, and a process can stop at any time. A handover whose groups
// cannot stop yet goes back to an earlier stage. Every entry has its time as ID.
module OperationHistory {
  pure val fault = "normal"
  pure val clocks = Map(1 -> 0, 2 -> -2) // The second one is behind.
  type Entry = { stage: int, at: int }
  var now: int
  var path: List[int]      // The stages that committed.
  var entries: List[Entry]
  var owed: List[Entry]    // What a process has to write after its commit.

  // Stage 1 closes, 2 has the cut, 3 freezes, 4 is the end.
  pure def after(stage) = if (stage == 0) Set(1) else if (stage == 1) Set(2, 4)
    else if (stage == 2) Set(3, 4) else if (stage == 3) Set(2, 4) else Set()
  val stage = if (path.length() == 0) 0 else path[path.length() - 1]
  def stamp(p) = {
    val clock = now + clocks.get(p)
    if (fault == "clock" or entries.length() == 0) clock else {
      val last = entries[entries.length() - 1].at
      if (last < clock) clock else last + 1
    }
  }

  action init = all { now' = 3, path' = [], entries' = [], owed' = [] }
  action step = any {
    all { now < 6, now' = now + 1, path' = path, entries' = entries, owed' = owed },
    { nondet p = Set(1, 2).oneOf()
      nondet goal = Set(1, 2, 3, 4).oneOf()
      any {
        all { after(stage).contains(goal), path.length() < 5,
          path' = path.append(goal), now' = now,
          if (fault == "apart")
            all { entries' = entries, owed' = owed.append({ stage: goal, at: stamp(p) }) }
          else
            all { entries' = entries.append({ stage: goal, at: stamp(p) }), owed' = owed } },
        // The answer to the request for this stage got lost.
        all { stage == goal, entries.length() < 6, path' = path, now' = now, owed' = owed,
          entries' = if (fault == "repeat") entries.append({ stage: goal, at: stamp(p) }) else entries },
      }
    },
    all { owed.length() > 0, entries' = entries.append(owed[0]), owed' = owed.tail(), path' = path, now' = now },
    // The process stops.
    all { now' = now, path' = path, entries' = entries, owed' = [] },
  }
  val recorded = entries.length() == path.length() and
    path.indices().forall(i => entries[i].stage == path[i])
  val ordered = entries.indices().forall(i => i == 0 or entries[i - 1].at < entries[i].at)
  val safety = recorded and ordered
}
