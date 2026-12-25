// Two writers change two streams whose rows are in a list that the Cell keeps,
// while a stream is deleted and a reader goes through the list in pages. A row
// moves to another place under its key, then to another key, and is gone at the
// last version.
module Lists {
  pure val fault = "normal"

  type Row = { key: int, sort: int, stream: int, version: int }

  pure val streams = Set(1, 2)
  pure val writers = Set(1, 2)
  pure val last = 4
  pure val none = { stream: 0, expected: 0 }

  // The row of a stream at a version. A stream without events has none.
  pure def rowsAt(s: int, n: int): Set[Row] =
    if (n == 0 or n == last) Set() else Set({ key: if (n == 3) 2 else 1, sort: (n + s) % 2, stream: s, version: n })

  // Rows with one key are in the order of their sort value and then their stream.
  pure def place(r: Row): int = 10 * r.sort + r.stream
  pure val end = 100

  // -1 for a deleted stream.
  var version: int -> int
  var rows: Set[Row]
  // The decision that a writer has made and not sent.
  var decided: int -> { stream: int, expected: int }
  // The rows of a commit that a second transaction has yet to store.
  var late: Set[Row]
  // The reader of the rows with one key. It has read those up to this place.
  var after: int
  var seen: List[{ stream: int, version: int }]
  // The streams that had this row at the first page and have not changed since.
  var steady: Set[int]

  pure val wanted = 1

  action init = all {
    version' = streams.mapBy(_ => 0),
    rows' = Set(),
    decided' = writers.mapBy(_ => none),
    late' = Set(),
    after' = 0,
    seen' = [],
    steady' = Set(),
  }

  action decide(w: int, s: int): bool = all {
    decided.get(w) == none,
    version.get(s) >= 0, version.get(s) < last,
    decided' = decided.set(w, { stream: s, expected: version.get(s) }),
    version' = version, rows' = rows, late' = late, after' = after, seen' = seen, steady' = steady,
  }

  // The transaction that stores the events replaces the rows of the stream. It
  // refuses a decision on another version.
  action commit(w: int): bool = {
    val d = decided.get(w)
    val fresh = version.get(d.stream) == d.expected
    val current = rowsAt(d.stream, d.expected + 1)
    val kept = if (fault == "leak") rows else rows.filter(r => r.stream != d.stream)
    all {
      d != none,
      decided' = decided.set(w, none),
      version' = if (fresh) version.set(d.stream, d.expected + 1) else version,
      rows' = if (fresh and fault != "late" or not(fresh) and fault == "stale" and version.get(d.stream) > 0) kept.union(current) else rows,
      late' = if (fresh and fault == "late") late.union(current) else late,
      steady' = if (fresh) steady.exclude(Set(d.stream)) else steady,
      after' = after, seen' = seen,
    }
  }

  action delete(s: int): bool = all {
    version.get(s) > 0,
    version' = version.set(s, -1),
    rows' = if (fault == "gone") rows else rows.filter(r => r.stream != s),
    steady' = steady.exclude(Set(s)),
    decided' = decided, late' = late, after' = after, seen' = seen,
  }

  // A page has one row, the first one after the last place of the page before.
  action read = {
    val matching = rows.filter(r => r.key == wanted)
    // A cursor that has only the stream leaves out rows with a later sort value.
    val rest = matching.filter(r => if (fault == "unsorted") r.stream > after % 10 else place(r) > after)
    all {
      after < end, seen.length() < 3,
      if (rest == Set()) all { seen' = seen, after' = end }
      else {
        val first = rest.filter(r => rest.forall(o => place(r) <= place(o)))
        nondet r = first.oneOf()
        // A page that counts rows instead starts too late after a removal.
        val done = fault == "offset" and seen.length() == 1 and matching.size() == 1
        all {
          after' = if (done) end else place(r),
          seen' = if (done) seen else seen.append({ stream: r.stream, version: r.version }),
        }
      },
      steady' = if (after == 0) matching.map(r => r.stream) else steady,
      version' = version, rows' = rows, decided' = decided, late' = late,
    }
  }

  action step = any {
    { nondet w = writers.oneOf() any {
      { nondet s = streams.oneOf() decide(w, s) },
      commit(w),
    } },
    { nondet s = streams.oneOf() delete(s) },
    read,
    all { version' = version, rows' = rows, decided' = decided, late' = late, after' = after, seen' = seen, steady' = steady },
  }

  // The list has what the events say at every moment, and nothing else.
  val exact = rows == streams.filter(s => version.get(s) > 0).map(s => rowsAt(s, version.get(s))).flatten()
  // A reader that has reached the end has met every row that stayed as it was.
  val whole = after == end implies steady.forall(s => seen.indices().exists(i => seen[i].stream == s))
  // It meets a stream again only if its row has changed.
  val once = seen.indices().forall(i => seen.indices().forall(j => i != j implies seen[i] != seen[j]))
  val safety = exact and whole and once
}
