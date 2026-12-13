import unittest

from scale import point, sustainable, verify


class ScalingTest(unittest.TestCase):
    def test_resource_series(self):
        for n in (1, 2, 4):
            for cpu in (.5, 2/n):
                self.assertEqual(point(f"{n}:{cpu}:300"), (n, cpu, 300))
        for bad in ["3:1:300", "4:1:300", "2:.5:0"]:
            with self.assertRaises(ValueError):
                point(bad)

    def test_capacity(self):
        result = dict(rate=100, seconds=60, success=6000, elapsed=60, p95=50,
                      delivery=800, drain=1, backlog=[60, 70, 80, 90], dispatch99=1)
        self.assertTrue(sustainable(result))
        for change in [dict(success=5999), dict(elapsed=61), dict(p95=101),
                       dict(delivery=2001), dict(drain=6), dict(dispatch99=11),
                       dict(backlog=[10, 30, 50, 80]), dict(backlog=[110]*4)]:
            self.assertFalse(sustainable(result | change))

    def test_receipts(self):
        rows = ["a|1|t|2", "b|1|u|1"]
        verify(rows, rows[::-1])
        for bad in [rows[:-1], rows + rows, [rows[0], "b|1|u|2"]]:
            with self.assertRaises(ValueError):
                verify(rows, bad)
