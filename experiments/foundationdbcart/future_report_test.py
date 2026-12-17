import unittest

from future_report import comparison, complete_seconds


class Alignment(unittest.TestCase):
    def test_boundaries(self):
        self.assertEqual(list(complete_seconds(12.5, 5)), [8, 9, 10, 11])
        self.assertEqual(list(complete_seconds(12, 5)), [7, 8, 9, 10, 11])

    def test_pair_matches_workload_order(self):
        def arm(run):
            s = {"N": 1, "Mean": 1, "P95": 1, "P99": 1}
            row = {
                "run": run,
                "n": 256,
                "path": "HTTP",
                "stats": {"client": s, "residual": s},
                "rate": run,
            }
            if run in (2, 3):
                row["future"] = dict.fromkeys(
                    ["submit", "pending", "resume", "whole"], s
                )
            return row

        self.assertEqual(
            [row[3] for row in comparison([arm(i) for i in range(1, 5)])],
            ["1/2", "4/3"],
        )
