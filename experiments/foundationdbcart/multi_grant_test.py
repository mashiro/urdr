import unittest

from multi_grant import Call, pack


def call(j, hints=(), **kw):
    return Call(j, hints, **kw)


class Packing(unittest.TestCase):
    def test_no_overlap_or_reusing_secondary_hints(self):
        rows = [call(63, (0,)), call(0, (1,)), call(1)]
        self.assertEqual([len(pack(rows, w)) for w in (1, 2, 4)], [0, 1, 1])
        rows[0] = call(63, (0, 1))
        self.assertEqual(pack(rows, 4), [1, 2])

    def test_no_skip_or_bridge(self):
        for middle in (None, call(1), call(3)):
            self.assertFalse(pack([call(1, (2, 3)), middle, call(2)], 4))

    def test_optimum_can_defer(self):
        rows = [call(0, (1,)), call(1, (2, 3, 4)), call(2), call(3), call(4)]
        self.assertEqual(pack(rows, 4), [2, 3, 4])

    def test_budget_boundaries(self):
        anchor = call(1, (2,), issue=10, selected=11, count=15)
        for second in (call(2, commit=10), call(2, ack=9750000011), call(2, count=2)):
            self.assertFalse(pack([anchor, second], 2))
            self.assertEqual(pack([anchor, second], 2, strict=False), [1])
        rows = [anchor, call(2, commit=9, ack=9750000010)]
        self.assertEqual(pack(rows, 2), [1])
        self.assertFalse(pack(rows, 2, margin=1))
        self.assertFalse(pack(rows, 2, budget=100000000))
        self.assertFalse(pack([call(1, (2,), count=32), call(2)], 2, strict=False, cap=32))

    def test_prior_counts_shared_pulls_once_and_excludes_partial(self):
        from multi_grant import prior
        rows = [call(0, times=(1, 4, 5, 7, 8, 10)), None,
                call(1, times=(12, 14, 15, 16, 17, 18))]
        result = prior(rows, [0, 2], [(1, 12), (0, 13)])
        self.assertEqual(result["reached"], 2)
        self.assertEqual(result["priorNS"], 3)
        self.assertEqual(result["savedNS"], 3)
        self.assertEqual(result["sqlNS"], 3)
        self.assertEqual(result["ackNS"], 3)
