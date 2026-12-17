import unittest

from owner import Cell, Conflict, Fenced, Mismatch, Request, Stale, consume


def move(source, target):
    cut = source.freeze(source.generation, target.name)
    target.copy(cut, "history")
    target.copy(cut, "outcomes")
    target.activate(cut)
    return cut


class Ownership(unittest.TestCase):
    def setUp(self):
        self.a = Cell("A", active=True)
        self.b = Cell("B")
        self.first = Request("id", "add", b"x", 0, ("x", "y"))

    def test_snapshot_allows_split_history(self):
        late = self.a.begin(1, self.first, snapshot=True)
        move(self.a, self.b)
        self.b.begin(2, Request("other", "add", b"z", 0, ("z",))).commit()
        late.commit()
        self.assertEqual(self.a.history[0], (1, ("A", 0, 1), "x"))
        self.assertEqual(self.b.history[0], (1, ("B", 0, 1), "z"))
        self.assertNotIn("id", self.b.outcomes)

    def test_guard_conflict_and_retry(self):
        for request in (self.first, Request("empty"), Request("no", rejection="sold")):
            with self.subTest(request=request):
                a = Cell("A", active=True)
                late = a.begin(1, request)
                move(a, Cell("B"))
                with self.assertRaises(Conflict):
                    late.commit()
                with self.assertRaises(Fenced):
                    a.begin(1, request)
                with self.assertRaises(Fenced):
                    a.begin(2, request)
                self.assertFalse(a.history or a.log or a.outcomes)

    def test_unknown_before_or_after_commit(self):
        for committed in (False, True):
            with self.subTest(committed=committed):
                a, b = Cell("A", active=True), Cell("B")
                attempt = a.begin(1, self.first)
                if committed:
                    attempt.commit()  # discard reply
                move(a, b)
                answer = b.begin(2, self.first).commit()
                self.assertEqual(answer, (2, ("A" if committed else "B", 0, 2), None))
                b.begin(2, Request("next", "add", b"z", 2, ("z",))).commit()
                self.assertEqual(b.begin(2, self.first).commit(), answer)
                for name, payload in (("add", b"w"), ("remove", b"x")):
                    with self.assertRaises(Mismatch):
                        b.begin(2, Request("id", name, payload))
                self.assertEqual(b.history, a.log + b.log)
                self.assertEqual(len(b.history), 3)
                self.assertEqual(len(b.outcomes), 2)

    def test_outcome_only_copy_and_concurrent_duplicate(self):
        for r in (Request("empty"), Request("no", rejection="sold")):
            duplicate = self.a.begin(1, r)
            self.a.begin(1, r).commit()
            with self.assertRaises(Conflict):
                duplicate.commit()
        self.a.begin(1, self.first).commit()
        move(self.a, self.b)
        for r in (Request("empty"), Request("no", rejection="sold")):
            self.assertEqual(self.b.begin(2, r).commit(), (0, None, r.rejection))
        with self.assertRaises(Stale):
            self.b.begin(2, Request("new"))
        self.assertEqual(len(self.a.log), 2)
        self.assertFalse(self.b.log)

    def test_no_freeze_receipt(self):
        # Source unreachable before freeze or reply lost after freeze.
        for frozen in (False, True):
            if frozen:
                self.a.freeze(1, "B")
            with self.assertRaises(Fenced):
                self.b.activate(None)
            with self.assertRaises(Fenced):
                self.b.begin(2, self.first)
        cut = self.a.freeze(1, "B")
        self.b.copy(cut, "history")
        self.b.copy(cut, "outcomes")
        self.b.activate(cut)
        with self.assertRaises(Fenced):
            self.b.activate(None)

    def test_retry_after_data_conflict_must_recheck_owner(self):
        attempt = self.a.begin(1, self.first)
        self.a.begin(1, self.first).commit()
        with self.assertRaises(Conflict):
            attempt.commit()
        move(self.a, self.b)
        with self.assertRaises(Fenced):
            self.a.begin(1, self.first)
        self.assertEqual(self.b.begin(2, self.first).commit(), (2, ("A", 0, 2), None))

    def test_interrupted_steps(self):
        self.a.begin(1, self.first).commit()
        with self.assertRaises(Fenced):
            self.b.begin(2, self.first)
        cut = self.a.freeze(1, "B")
        self.assertEqual(self.a.freeze(1, "B"), cut)
        with self.assertRaises(Fenced):
            self.a.freeze(1, "C")
        with self.assertRaises(Fenced):
            Cell("C").copy(cut, "history")
        independent = Cell("D", active=True)
        independent.begin(1, self.first).commit()
        self.assertEqual(len(independent.log), 2)
        for part in ("history", "outcomes"):
            with self.assertRaises(Fenced):
                self.b.activate(cut)
            for cell in (self.a, self.b):
                with self.assertRaises(Fenced):
                    cell.begin(2, self.first)
            self.b.copy(cut, part)
            self.b.copy(cut, part)
        self.b.history.reverse()
        with self.assertRaises(Fenced):
            self.b.activate(cut)
        self.b.copy(cut, "history")
        self.b.activate(cut)
        with self.assertRaises(Fenced):
            self.a.begin(1, self.first)
        self.b.begin(2, Request("next", expected=2, events=("z",))).commit()
        self.b.activate(cut)
        with self.assertRaises(Fenced):
            self.b.copy(cut, "history")
        self.assertEqual(len(self.b.history), 3)

    def test_return_to_same_address(self):
        old = move(self.a, self.b)
        fresh = Cell("A2")
        move(self.b, fresh)
        with self.assertRaises(Fenced):
            self.b.activate(old)
        with self.assertRaises(Fenced):
            fresh.begin(1, self.first)
        with self.assertRaises(Fenced):
            self.a.begin(3, self.first)
        fresh.begin(3, self.first).commit()
        self.assertEqual(fresh.log[0][1], ("A2", 0, 1))

    def test_predecessor_barrier(self):
        self.a.begin(1, self.first).commit()
        move(self.a, self.b)
        self.b.begin(2, Request("next", expected=2, events=("z",))).commit()
        receipts = {}
        with self.assertRaises(Stale):
            consume(receipts, self.b.log[0])
        for event in self.a.log + self.b.log:
            consume(receipts, event)
            consume(receipts, event)
        self.assertEqual(list(receipts.values()), ["x", "y", "z"])
        self.assertEqual(list(receipts), [("A", 0, 1), ("A", 0, 2), ("B", 0, 1)])
