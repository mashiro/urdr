import unittest

from rotation import quiet_start, lap


class Gate(unittest.TestCase):
    def test_quiet(self):
        self.assertEqual(quiet_start(None, 0, 0.99), 0)
        self.assertIsNone(quiet_start(0, 59, 1))
        self.assertEqual(quiet_start(0, 60, .5), 0)

    def test_lap(self):
        self.assertTrue(lap([*range(21, 64), *range(22)]))
        self.assertFalse(lap([0, 1, 0]))
        self.assertFalse(lap([0]*65))


class Delivery(unittest.TestCase):
    def test_decompose(self):
        from rotation import components, decompose
        batches = [(1, 3, 4, 5, 6, 8), (10, 12, 13, 14, 15, 17)]
        self.assertEqual(components(batches[0]), [2, 1, 2, 2])
        # A partially overlapping grant contributes time, never a start.
        row = {"commit": 2, "batch0": batches[1], "0": [1, 8, 2, 1, 1, 1, 2]}
        r = decompose(row, "0", batches)
        self.assertEqual(r["prior"], [1, 1, 2, 2, 2])
        self.assertEqual(r["count"], 0)
        self.assertEqual(r["lag"], 16)

    def test_rotation(self):
        from rotation import windows
        grants = [(10*i, 10*i+2, 10*i+3, 10*i+4, 10*i+5, 10*i+7) for i in range(66)]
        lanes = [i % 64 for i in range(66)]
        self.assertEqual(windows(grants, lanes, 64), (640, True))
        self.assertIsNone(windows(grants, lanes, 63))
        lanes[30] = 31
        self.assertEqual(windows(grants, lanes, 64), (640, False))

    def test_last_64_touch_every_lane(self):
        from rotation import sweep
        batches = [(10*i, 10*i+2, 10*i+3, 10*i+4, 10*i+5, 10*i+7) for i in range(65)]
        lanes = [51, *range(64)]
        self.assertEqual(sweep(batches, lanes, 64), [128, 64, 128, 128, 189])
        self.assertIsNone(sweep(batches, lanes, 63))
