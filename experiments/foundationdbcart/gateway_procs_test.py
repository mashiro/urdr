import unittest
from unittest.mock import patch

import gateway_arrivals as g


class Parallelism(unittest.TestCase):
    def test_quota_independent(self):
        with patch.object(g.r, "cluster", "test", create=True), patch.object(g.r, "start") as start:
            for cpu in (1, 2):
                for slots in (1, 2):
                    g.role("storage", "storage", cpu, "384m", "storage", slots)
                    args = start.call_args.args
                    self.assertEqual(args[1], cpu)
                    self.assertIn(f"GOMAXPROCS={slots}", args)

    def test_cumulative(self):
        import gateway_procs as p
        self.assertEqual(p.audit_total(20, [3, 2], 2, "durable OK events=25"), 25)
        with self.assertRaises(ValueError):
            p.audit_total(20, [3, 2], 2, "durable OK events=5")

    def test_order(self):
        import gateway_procs as p
        self.assertEqual(p.ORDER[:4], p.ORDER[4:][::-1])
        self.assertEqual(set(p.ORDER), {"S1", "S2", "D1", "D2"})

    def test_slot_effects(self):
        import procs_report as report
        cells = {"S2": 1, "S1": 1.2, "D1": 1.3, "D2": 1.1}
        self.assertEqual(report.verdict(cells), (True, True, True))
        cells["D2"] = 1.27
        self.assertEqual(report.verdict(cells), (True, False, False))

    def test_pooled_mean(self):
        import procs_report as report
        a, b = [3, 1., 1., 1.], [1, 3., 3., 3.]
        report.check_pool([4, 1.5, 3., 3.], [a, b])
        with self.assertRaises(ValueError):
            report.check_pool([4, 2., 3., 3.], [a, b])

    def test_retained_round(self):
        from contextlib import redirect_stdout
        from pathlib import Path
        import procs_report as report
        text = Path("raw/gateway-procs.log").read_text()
        reverse = Path("raw/gateway-procs-reverse.log").read_text()
        with redirect_stdout(None):
            report.report(text, reverse)
            with self.assertRaises(ValueError):
                report.report(text.replace("config storage 2", "config storage 1", 1), reverse)
            with self.assertRaises(ValueError):
                report.report(text.replace('"drops":0', '"drops":1', 1), reverse)
            with self.assertRaises(ValueError):
                report.report(text.replace("durable OK events=11558", "durable OK events=5779"), reverse)
