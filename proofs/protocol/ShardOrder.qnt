// Three events A1, B1, A2 share one shard. A View with no parking offers
// its destination one at a time, but can acknowledge a prefix of the whole
// grant. A lost reply and a refusal both leave the event unconfirmed. The
// destination may have accepted it, so the next grant may repeat a send.
module ShardOrder {
  pure val fault = "normal"
  var s: { through: int, confirmed: int, offered: int }

  action init = s' = { through: 0, confirmed: 0, offered: 0 }

  action offer = all {
    s.offered < 3,
    s.offered == s.confirmed or fault == "batch",
    s' = { ...s, offered: s.offered + 1 }
  }
  action accept = all {
    s.offered > s.confirmed,
    s' = { ...s, confirmed: s.offered }
  }

  // End this grant after a failure, at the cutoff or with all events
  // confirmed. A new grant begins at the durable checkpoint.
  action finish = {
    val checkpoint = if (fault == "ack") s.offered else s.confirmed
    s' = { through: checkpoint, confirmed: s.confirmed, offered: checkpoint }
  }
  action lose = s' = { ...s, confirmed: s.through, offered: s.through }
  action step = any { offer, accept, finish, lose }

  val ordered = s.offered <= s.confirmed + 1
  val prefix = s.through <= s.confirmed
  val safety = ordered and prefix
}
