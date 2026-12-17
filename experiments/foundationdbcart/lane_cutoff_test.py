import unittest

from lane_cutoff import inspect_prefix, measure, qualifies, choose


class Cutoff(unittest.TestCase):
    def test_wrap_and_boundary(self):
        probe = dict(Checked=7, Other=[63, 1, 3], Unknown=0, Pending=0)
        for cap, result in [(None, (7, [63, 1, 3])), (63, (3, [63, 1])),
                            (3, (3, [63, 1])), (2, (2, [63]))]:
            self.assertEqual(inspect_prefix(62, probe, cap), result)
        probe["Other"] = [63]
        self.assertEqual(inspect_prefix(62, probe, 3), (3, [63]))
        self.assertEqual(inspect_prefix(62, probe, 63), (7, [63]))
        probe.update(Checked=0, Other=None)
        self.assertEqual(inspect_prefix(62, probe, 16), (0, []))

    def test_incomplete_or_impossible_suffix(self):
        for patch in [dict(Other=[4, 3]), dict(Other=[3, 3]), dict(Other=[2]),
                      dict(Other=[5]), dict(Other=[67]), dict(Checked=64),
                      dict(Unknown=1), dict(Pending=1)]:
            probe = dict(Checked=2, Other=[3], Unknown=0, Pending=0)
            probe.update(patch)
            with self.assertRaises(AssertionError):
                inspect_prefix(2, probe, 1)

    def test_signal_does_not_imply_candidate(self):
        calls = [(5, 1, [2, 3]), (6, 4, [5]), (7, None, []), (8, 1, [2, 3])]
        waits = [(5, 6, 4), (5, 7, 2)]
        counts = measure(calls, waits, waits[:1], 0)
        self.assertEqual(counts["signals"], 2)
        self.assertEqual(counts["following"], 1)
        self.assertEqual(counts["different"], 1)
        self.assertEqual(counts["match"], 0)
        self.assertEqual(counts["covered"], 1)
        self.assertEqual(counts["explicit"], 0)
        self.assertEqual(counts["opportunities"], 1)
        self.assertFalse(qualifies(counts))

    def test_selection(self):
        self.assertEqual(choose({8: [True]*7+[False], 16: [True]*8, 24: [True]*8}), 16)
        self.assertIsNone(choose({8: [True]*7, 16: [False]*8}))

    def test_thresholds_and_missing_denominators(self):
        c = dict(signals=20, one=18, two=15, opportunities=30,
                 covered=6, tails=12, following=20, different=18, match=18)
        self.assertTrue(qualifies(c))
        for field in ("one", "two", "covered", "different", "match"):
            self.assertFalse(qualifies({**c, field: c[field]-1}))
        for field in ("signals", "opportunities", "tails", "following"):
            self.assertFalse(qualifies({**c, field: 0}))
        self.assertFalse(qualifies(dict(c, opportunities=31)))

    def test_sparse_bin_and_empty_next(self):
        calls = [(0, 3, [4]), (1, 3, [4, 5]), (2, None, [])]
        c = measure(calls, [(0, 1, 4), (0, 1, 5)], [], 0)
        self.assertEqual(c["sparse_missed"], 1)
        self.assertEqual(c["following"], 1)
        self.assertEqual(c["different"], 0)
