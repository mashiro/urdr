import unittest

from variance import stable, intervals


class Variance(unittest.TestCase):
    def test_threshold(self):
        rows = [(100, 10, 10)] * 3
        self.assertTrue(stable(rows + [(99, 12, 12)], 100))
        self.assertFalse(stable(rows + [(98, 12, 12)], 100))
        self.assertFalse(stable(rows + [(100, 10, 13)], 100))

    def test_carry_and_drain(self):
        bins = {0: {"commit": [3], "ack0": [1], "ack1": [2]},
                1: {"ack0": [2], "ack1": [1]}}
        self.assertEqual(list(intervals(bins)), [(2, 1), (0, 0)])
        del bins[1]["ack1"]
        with self.assertRaises(AssertionError):
            list(intervals(bins))

    def test_resource_guard(self):
        from variance import pressure
        sample = ["2026-12-14T00:00:00Z", "hostKiB 15000000", "45%",
                  "2100000", "avg10=0.20", "990000000", "123"]
        self.assertEqual(pressure(sample), (1,15000000,45,2100000,0.2,990000000))
        for index, bad in [(1,"hostKiB 12000000"), (2,"14%"), (3,"900000"),
                           (4,"avg10=5.00"), (5,"100")]:
            changed = sample.copy()
            changed[index] = bad
            with self.assertRaises(AssertionError):
                pressure(changed)

    def test_reject_missing_and_duplicate_audits(self):
        from variance import verify_audits
        rows = [("x0", 2, 4, 64), ("x1", 2, 4, 64)]
        verify_audits({"x": 2}, rows)
        for bad in (rows[:1], rows*2, rows[:1]+[("x1", 2, 3, 64)]):
            with self.assertRaises(AssertionError):
                verify_audits({"x": 2}, bad)
