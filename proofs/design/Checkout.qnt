// A command writes address A7
// and order A8 together. Another command can change the address at A9.
// An independent notification can stall before another order B. Two
// View generations process A7 and A8, both targeted. The first permits
// omission of A7, the replacement explicitly repairs that omission.
// No View dependency on the notification. Each action commits at just
// one store. The receiver deduplicates by effect key, not by address.
module Checkout {
  type State = {
    version: int, first: str, second: bool, rebuilt: int, public2: bool,
    owner: int, sentBy: int, accepted: int, retries: int,
    parked: bool, ack: bool, b: bool, address: int, fault: str
  }
  var s: State
  pure def start(f) = {
    version: 6, first: "missing", second: false, rebuilt: 0, public2: false,
    owner: 1, sentBy: 0, accepted: 0, retries: 0, parked: false, ack: false,
    b: false, address: 0, fault: f
  }
  action init = s' = start("ok")
  action initFaultAddress = s' = start("address")
  action initFaultToken = s' = start("token")
  action initFaultCursor = s' = start("cursor")
  action initFaultResolve = s' = start("resolve")
  action initFaultHandoff = s' = start("owner")
  action initFaultRebuild = s' = start("rebuild")

  action commit = all {
    s.version == 6, s' = s.with("version", 8)
  }
  action change = all { s.version == 8, s' = s.with("version", 9) }
  action view7(result) = all {
    s.first == "missing", not(s.public2), s' = s.with("first", result)
  }
  action view8 = all {
    s.first != "missing", not(s.public2), s' = s.with("second", true)
  }
  action repair = all {
    s.rebuilt < 2,
    s' = s.with("rebuilt", s.rebuilt + 1)
          .with("accepted", if (s.fault == "rebuild" and s.accepted > 0) 3 else s.accepted)
  }
  action swap = all {
    s.rebuilt == 2, s.second, not(s.public2), s' = s.with("public2", true)
  }
  // One in-flight message at a time. A response can be lost after
  // acceptance. The old sender can still finish I/O after a Split.
  action send = all {
    not(s.ack), s.sentBy == 0, s.retries < 2,
    s' = s.with("sentBy", s.owner).with("retries", s.retries + 1)
          .with("address", if (s.fault == "address" and s.version == 9) 9 else 7)
  }
  action timeout = all {
    s.sentBy != 0, not(s.ack),
    s' = s.with("parked", true).with("ack", s.fault == "resolve")
  }
  action independent = all { s.parked, s' = s.with("b", true) }
  action split = all { s.owner == 1, s' = s.with("owner", 2) }
  // A changed effect key can defeat even perfect per-key deduplication.
  // In normal operation there is a single key, 1. A broken handoff can
  // instead use key 2. Code 3 in accepted means both keys committed.
  action arrive = {
    val key = if (s.fault == "owner") s.sentBy else 1
    all {
      s.sentBy != 0,
      s' = s.with("sentBy", 0).with("accepted",
        if (s.accepted == 0 or s.accepted == key) key else 3)
    }
  }
  action reconcile = all {
    s.accepted > 0, not(s.ack), s' = s.with("ack", true).with("parked", false)
  }
  action step = any {
    commit,
    all {
      s.version >= 8,
      any { change, view7("applied"), view7("omitted"), view8, repair, swap,
            send, timeout, independent, split, arrive, reconcile }
    },
    s' = s
  }
  val applied = if (s.public2) s.rebuilt == 2
                else s.second and (s.first == "applied" or s.fault == "token")
  val passed = s.ack or (s.b and s.fault == "cursor")
  val safety = and {
    s.address != 9,
    applied == (s.public2 or (s.first == "applied" and s.second)),
    passed implies (s.accepted != 0 and not(s.parked)),
    s.accepted != 3,
    s.ack implies s.accepted == 1
  }
  val noWitness = not(s.ack and s.b and s.version == 9 and s.owner == 2
    and s.retries == 2 and s.public2 and s.first == "omitted" and applied)
}
