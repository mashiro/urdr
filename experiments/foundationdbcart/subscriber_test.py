import unittest
from subscriber import partition


class Accounting(unittest.TestCase):
    def test_clip_and_overlap(self):
        spans = [(0, 8, "pull"), (8, 15, "ack"), (4, 11, "wait")]
        self.assertEqual(partition(2, 18, spans),
                         {"pull": 2, "pull+wait": 4, "ack+wait": 3, "ack": 4, "gap": 3})
        self.assertEqual(partition(20, 18, spans), {})

    def test_same_kind(self):
        self.assertEqual(partition(0, 6, [(0, 5, "empty"), (2, 6, "empty")]),
                         {"empty": 6})

    def test_shard_order(self):
        from subscriber import ordered
        a = (1, 2, 3, 4, 5, 8)
        b = (4, 7, 8, 9, 10, 11)
        ordered([(0, 1, a), (0, 2, a), (0, 3, b)])
        with self.assertRaises(AssertionError):
            ordered([(0, 2, a)])
        with self.assertRaises(AssertionError):
            ordered([(0, 1, b), (0, 2, a)])
        with self.assertRaises(AssertionError):
            ordered([(0, 1, a), (1, 1, a)])

    def test_canceled_miss_and_oversleep(self):
        from subscriber import timelines, event
        row = dict(slot=0, pos="s1.name.MDox", commit=0, recorded=0,
                   batch0=(40_000_000, 40_000_001, 40_000_002, 40_000_003,
                           40_000_004, 40_000_005),
                   **{"0": [0, 40_000_000, 1, 1, 1, 1, 1]})
        name = event.ARM+"0"
        samples = [[0, name, "", 0, 2, 30_000_002, 30_000_005, True],
                   [0, name, row["pos"], 39_000_000, 40_000_001, 0, 0, False],
                   [0, name, "", 41_000_000, 42_000_000, 72_000_000, 43_000_000, False]]
        stats = dict(Acks=1, Empty=2, Pulls=3, Scans=3, Gets=384, Checked=129)
        timelines({"cart": row}, samples, "0", 1, stats)
        self.assertEqual(row["prior0"], {"empty": 2, "wait": 30_000_000,
                                         "late": 3, "gap": 9_999_995})
        with self.assertRaises(AssertionError):
            timelines({"cart": row}, samples[:1], "0", 1, stats)
