// One change of the emission contract at a time and the omissions of two
// operators in one Cell. A list holds the omissions that are reserved, because
// storage finds a record only by its ID. An answer can get lost, so every
// request repeats. Several Cells are outside this model.
module RunningOperations {
  pure val fault = "normal"
  pure val last = 3
  pure val ids = Set(1, 2)
  type State = {
    now: int, stage: int, begun: int, began: int,
    omission: int -> str, listed: List[int]
  }
  var s: State

  action init = s' = { now: 1, stage: 0, begun: 0, began: 0,
    omission: ids.mapBy(_ => "none"), listed: [] }
  action step = any {
    all { s.now < last, s' = { ...s, now: s.now + 1 } },
    // Stage 1 closes, 2 has the cut. A handover goes on to 3, where its groups
    // freeze, and 4, where they are frozen. It returns to 2 when their last
    // worker left something. The end clears the running operation.
    all { s.stage == 0, s' = { ...s, stage: 1, begun: s.now, began: s.now } },
    all { s.stage == 1,
      s' = { ...s, stage: 2, begun: if (fault == "stage") s.now else s.begun } },
    { nondet stop = Set(2, 3, 4).oneOf()
      all { s.stage >= 2, s.stage != stop, s.stage + stop != 6,
        s' = { ...s, stage: stop, begun: if (fault == "stage") s.now else s.begun } } },
    all { s.stage > 0, s' = { ...s, stage: 0, begun: 0, began: 0 } },
    { nondet id = ids.oneOf()
      any {
        all { s.omission.get(id) == "none", s' = { ...s,
          omission: s.omission.set(id, "reserved"), listed: s.listed.append(id) } },
        all { s.omission.get(id) != "none", s.listed.length() < 3,
          s' = if (fault == "repeat") { ...s, listed: s.listed.append(id) } else s },
        // An abort also rules out an ID that has reserved nothing.
        all { s.omission.get(id) != "ended", s' = { ...s,
          omission: s.omission.set(id, "ended"),
          listed: if (fault == "release") s.listed
            else s.listed.select(other => other != id) } },
      }
    },
    s' = s,
  }
  val reserved = s.listed.length() == ids.filter(id => s.omission.get(id) == "reserved").size() and
    s.listed.indices().forall(i => s.omission.get(s.listed[i]) == "reserved")
  val dated = s.begun == s.began
  val safety = reserved and dated
}
