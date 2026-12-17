import unittest
from offline import disk, rpc, target


class AuditTest(unittest.TestCase):
    def test_rate_ratio_excludes_left_boundary(self):
        points = [(0, 100, 1, 0, 0), (1, 10, .01, 0, 0), (2, 30, .09, 0, 0)]
        self.assertAlmostEqual(disk(points, 0, 2)[1], 2.5)

    def test_two_visits_without_ordinal_averaging(self):
        rows = [dict(stage=f"r{r}-256-{s}", interval=i)
                for r in range(4) for s in (2, 4) for i in range(1, 10)]
        self.assertEqual(len(target(rows)), 18)
        self.assertEqual(len(target(rows, skip=2)), 14)
        self.assertEqual({x["stage"] for x in target(rows)}, {"r1-256-2", "r1-256-4"})

    def test_pool_by_completed_calls(self):
        def sample(n, ns):
            return {"CommitDecision": {"Calls": n, "Nanoseconds": ns}}

        self.assertEqual(rpc([sample(1, 10), {}],
                             [sample(2, 1000010), sample(3, 9000000)],
                             "CommitDecision"), 2.5)
