// One subscriber on one shard with three events. Tickets are grants in the
// order they are issued. A handler keeps running after it lost its grant.
module Grants {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type Ticket = { done: int, end: int, version: int }
  type State = {
    ack: int,
    last: int,
    leased: bool,
    revoked: bool,
    paused: bool,
    version: int,
    tickets: int -> Ticket,
    handled: Set[int],
    // False once a grant or an acknowledgement broke a rule of fenced.
    valid: bool
  }
  var s: State

  pure val events = 1.to(3)
  pure val ticketIds = 1.to(3)

  action init = s' = {
    ack: 0,
    last: 0,
    leased: false,
    revoked: false,
    paused: false,
    version: 1,
    tickets: ticketIds.mapBy(_ => { done: 0, end: 0, version: 0 }),
    handled: Set(),
    valid: true
  }

  action grant(matches) = {
    nondet end = (s.ack + 1).to(3).oneOf()
    all {
      matches or fault == "contract",
      not(s.leased),
      s.ack < 3,
      s.last < 3,
      not(s.paused) or fault == "pause",
      s' = { ...s,
        tickets: s.tickets.set(s.last + 1, { done: s.ack, end: end, version: s.version }),
        last: s.last + 1,
        leased: true,
        revoked: false,
        valid: s.valid and not(s.paused) and matches }
    }
  }

  action handle(i) = {
    val ticket = s.tickets.get(i)
    all {
      i <= s.last,
      ticket.done < ticket.end,
      s' = { ...s,
        tickets: s.tickets.set(i, { ...ticket, done: ticket.done + 1 }),
        handled: s.handled.union(Set(ticket.done + 1)) }
    }
  }

  action expire = all {
    s.leased,
    s' = { ...s, leased: false }
  }

  // A handler acknowledges its whole grant or the prefix it finished. A pause
  // does not take the grant away.
  action acknowledge(i) = {
    val ticket = s.tickets.get(i)
    val current = s.leased and i == s.last and not(s.revoked)
    nondet through = events.oneOf()
    all {
      i <= s.last,
      current or fault == "late",
      through <= (if (fault == "early") ticket.end else ticket.done),
      through > s.ack or fault == "late",
      s' = { ...s,
        valid: s.valid and through > s.ack and ticket.version == s.version,
        ack: through,
        leased: false }
    }
  }

  // An outage before any work returns the grant unchanged. A previous
  // holder cannot give back the grant of a worker already retrying it.
  action giveBack(i) = all {
    s.leased,
    not(s.revoked),
    i <= s.last,
    i == s.last or fault == "other",
    s' = { ...s, leased: false, valid: s.valid and i == s.last,
      ack: if (fault == "discard") s.tickets.get(i).end else s.ack }
  }

  action pause = s' = { ...s, paused: not(s.paused) }

  // A newer release takes the subscriber over. It revokes the grant and lets
  // the lease run out, so that the old handler has time to stop.
  action release = all {
    s.version == 1,
    s' = { ...s, version: 2, revoked: s.leased and fault != "release" }
  }

  action step = {
    nondet matches = Set(true, false).oneOf()
    nondet i = ticketIds.oneOf()
    any {
      grant(matches),
      expire,
      pause,
      release,
      handle(i),
      acknowledge(i),
      giveBack(i),
      s' = s
    }
  }

  // No acknowledged event is left unhandled.
  val covered = 1.to(s.ack).subseteq(s.handled)
  // No grant is issued in a pause or to a mismatched worker. An
  // acknowledgement moves forward and comes from the version in charge.
  val fenced = s.valid
  val safety = fenced and covered
}
