import unittest

from demand import predictions, opportunities, observed


class Demand(unittest.TestCase):
    def test_streak_reset_and_age(self):
        rows = [(1, 0, 0), (2, 0, 0), (3, None, 0), (4, 1, 0),
                (5, 0, 30_000_000), (6, 2, 0), (7, 3, 0)]
        states = [rules for _, _, rules in predictions(rows)]
        self.assertEqual(states[1], {"any", "run2"})
        self.assertEqual(states[2], set())
        self.assertEqual(states[3], {"any"})
        self.assertTrue({"any", "run2", "diff2", "old", "diffOld", "early5"} <= states[4])
        self.assertIn("diff4", states[-1])
        burst = list(predictions([(n, n, 0) for n in range(6)]))
        self.assertEqual([t for t, _, rules in burst if "early5" in rules], [1, 2, 3, 4])

    def test_spare_lanes(self):
        spans = [(1, 5, 0), (1, 4, 1), (2, 6, 1), (3, 8, 2), (9, 8, 3)]
        calls = [(t, 0, {"any"}) for t in (1, 3, 4, 6, 8)]
        self.assertEqual([n for _, _, _, n in opportunities(calls, spans)], [1, 2, 2, 1, 0])

    def test_no_future_or_tie(self):
        calls = [(2, 0, {"any"}), (6, None, set())]
        self.assertEqual(list(observed(calls, [(2, True), (3, False), (7, True)])),
                         [(set(), True), ({"any"}, False), (set(), True)])
