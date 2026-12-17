import unittest

import app_budget as b


class BudgetTest(unittest.TestCase):
    def test_nested_rpc_and_background_work(self):
        row = {"adds": 10, "seconds": 1, "vus": 1, "version": "tuned"}
        counts = [1, 10, 10, 10, 11, 11, 20]
        costs = [50, 500, 100, 100, 110, 330, 100]
        for side, scale in (("before", 2), ("after", 3)):
            ack = {"Calls": scale, "Nanoseconds": scale * 900000000}
            row[side] = {"apps": [{}], "rpc": [{"Ack": ack}]}
            for op, count, cost in zip(b.OPS, counts, costs, strict=True):
                layer = "apps" if op in b.APP else "rpc"
                row[side][layer][0][op] = {
                    "Calls": scale * count, "Nanoseconds": scale * cost * 1000000}
        p = b.measure(row)
        self.assertEqual(p.cycle, 100)
        self.assertEqual(p.parts, [11, 33, 10, 21, 25])
        self.assertEqual(p.means[0], 50)
        row["after"]["rpc"][0]["ReadHistory"]["Calls"] += 1
        with self.assertRaises(ValueError):
            b.measure(row)

    def test_pool_by_successes(self):
        a = b.Budget(2, 1, 1, [1] * 7, [10] * 7)
        c = b.Budget(8, 1, 1, [4] * 7, [80] * 7)
        pooled = b.pool([a, c])
        self.assertEqual(pooled.cycle, 200)
        self.assertEqual(pooled.means[0], 18)
        self.assertAlmostEqual(sum(pooled.parts), pooled.cycle)

    def test_signed_offsets(self):
        self.assertEqual(b.shares([6, -1], [0, 1]), [150, -50])
        self.assertIsNone(b.shares([1], [1]))

    def test_failed_or_missing_checks(self):
        for line in ("checks: 31 passed, 1 failed", "", "checks: 30 passed, 0 failed"):
            with self.assertRaises(ValueError):
                b.check(line, 31)

    def test_local_real_windows(self):
        rows = b.local("future-history")
        self.assertEqual(len(rows), 5)
        self.assertEqual(rows[0].adds, 81214 - 20571)
        self.assertEqual(rows[0].counts[0], 89367 - 22644)
        self.assertAlmostEqual(sum(rows[0].parts), rows[0].cycle)

    def test_local_schedule(self):
        self.assertEqual(b.schedule("local-app")[4], (320, 256))
        self.assertEqual(b.schedule("future-history")[-1], (160, 32))

    def test_parallel_read_bound(self):
        p = b.Budget(10, 1, 1, [10] * 7, [10, 300, 60, 40, 50, 200, 70])
        self.assertEqual(b.read_bound(p), 4)
