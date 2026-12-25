// Two processes rebuild the claims of three streams in pages, which can end in
// the middle of a stream. Streams are deleted between any two steps, and an
// answer can get lost.
module Pages {
  pure val fault = "normal"

  // The last stream that is done, then the stream in which the page ended with
  // the number of its claims that are done.
  type Cursor = { after: int, stream: int, skip: int }
  type Page = { at: Cursor, claims: Set[(int, int)], next: Cursor, done: bool }

  pure val streams = [1, 2, 3]
  pure val held = 2
  pure val limit = 3
  pure val processes = Set(1, 2)
  pure val start = { after: 0, stream: 0, skip: 0 }
  pure val idle = { at: { after: -1, stream: 0, skip: 0 }, claims: Set(), next: start, done: false }

  pure def claimsOf(ids: Set[int]): Set[(int, int)] = tuples(ids, 1.to(held))

  var alive: Set[int]
  // The claims, the cursor and the end of the rebuild change in one transaction.
  var claimed: Set[(int, int)]
  var cursor: Cursor
  var rebuilt: bool
  // A page that a process has read but not sent.
  var pages: int -> Page

  action init = all {
    alive' = streams.indices().map(i => streams[i]),
    claimed' = Set(),
    cursor' = start,
    rebuilt' = false,
    pages' = processes.mapBy(_ => idle),
  }

  // page reads the streams that exist now, from the cursor on.
  def page(at: Cursor): Page = {
    val end = streams.foldl({ claims: Set(), next: at, skip: at.skip, left: limit }, (acc, s) =>
      if (acc.left == 0 or s <= at.after or not(alive.contains(s))) acc
      else {
        val skip = if (s == at.stream or fault == "skip") acc.skip else 0
        val last = if (held - skip > acc.left) skip + acc.left else held
        {
          claims: acc.claims.union((skip + 1).to(last).map(n => (s, n))),
          next: if (last < held) { after: acc.next.after, stream: s, skip: last } else { after: s, stream: 0, skip: 0 },
          skip: 0,
          left: acc.left - (last - skip),
        }
      })
    { at: at, claims: end.claims, next: end.next, done: end.left > 0 }
  }

  action read(p: int): bool = all {
    not(rebuilt),
    pages' = pages.set(p, page(cursor)),
    alive' = alive, claimed' = claimed, cursor' = cursor, rebuilt' = rebuilt,
  }

  // The Cell takes a page only for the cursor that it has, and leaves out the
  // streams that are gone. A process whose answer got lost reads the cursor.
  action record(p: int): bool = {
    val sent = pages.get(p)
    all {
      sent != idle,
      pages' = pages.set(p, idle),
      if (not(rebuilt) and sent.at == cursor) all {
        claimed' = claimed.union(sent.claims.filter(c => alive.contains(c._1) or fault == "gone")),
        cursor' = sent.next,
        rebuilt' = sent.done,
      } else all { claimed' = claimed, cursor' = cursor, rebuilt' = rebuilt },
      alive' = alive,
    }
  }

  action delete(s: int): bool = all {
    alive.contains(s),
    alive' = alive.exclude(Set(s)),
    claimed' = claimed.filter(c => c._1 != s),
    cursor' = cursor, rebuilt' = rebuilt, pages' = pages,
  }

  action step = any {
    { nondet p = processes.oneOf() any { read(p), record(p) } },
    { nondet s = Set(1, 2, 3).oneOf() delete(s) },
    all { alive' = alive, claimed' = claimed, cursor' = cursor, rebuilt' = rebuilt, pages' = pages },
  }

  // Every stream that is left has all of its claims in the end.
  val complete = rebuilt implies claimsOf(alive).subseteq(claimed)
  // A deleted stream never keeps a value from the others.
  val released = claimed.subseteq(claimsOf(alive))
  val safety = complete and released
}
