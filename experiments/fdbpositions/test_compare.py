import unittest
from compare import compare


class TestComparison(unittest.TestCase):
    def setUp(self):
        self.rows = [
            dict(Source=str((name, i, arm)), Layout=arm, Workload=name, Pair=i,
                 Workers=2, Commands=8192, Success=8192, Audit="pass", Errors=0,
                 Conflicts=int(arm == "A"), P95ms=1, P99ms=2,
                 CommandsPerSecond=115 if arm == "B" else 100)
            for name in ("uniform", "shard", "hot", "batch")
            for i in range(1, 5)
            for arm in ("AB" if i % 2 else "BA")
        ]

    def test_boundaries(self):
        self.rows[1]["P95ms"] = 1.1
        self.assertFalse(compare(self.rows))
        self.rows[2]["P99ms"] = 2.21
        self.assertTrue(compare(self.rows))

    def test_variation(self):
        self.rows[9]["CommandsPerSecond"] = 140
        self.assertTrue(compare(self.rows))

    def test_missing_or_failed(self):
        with self.assertRaises(ValueError):
            compare(self.rows[:-1])
        self.rows[0]["Audit"] = "missing"
        self.assertTrue(compare(self.rows))

    def test_conflicts(self):
        self.rows[9]["Conflicts"] = 1
        self.assertTrue(compare(self.rows))
