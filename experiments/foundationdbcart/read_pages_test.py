import unittest
from unittest.mock import patch

import read_pages as rp


class Pages(unittest.TestCase):
    def test_saved_calls_and_window_comparison(self):
        for arm in ("A1", "B1", "B2", "A2"):
            rows = rp.parse((rp.b.RAW / f"pages-{arm}.log").read_text())
            for row in rows:
                pages = row["pages"]
                self.assertEqual(pages["GetCart"]["ranges"], row["adds"])
                self.assertEqual(pages["GetTotals"]["equal"], row["adds"])
                self.assertEqual(pages["AddItem"]["ranges"], pages["CreateCart"]["count"])
            with patch("builtins.print") as output:
                rp.app_windows.report(rows)
            self.assertEqual(output.call_count, 3)
            delta = rp.read_growth(*rows)
            self.assertAlmostEqual(sum(delta["share_pct"].values()), 100)
            if arm == "A1":
                self.assertAlmostEqual(delta["share_pct"]["query_heads"], 49.61, places=2)

    def test_pair_rejects_tail_regression(self):
        def stage(policy, rate, wait, tail):
            return dict(policy=policy, vus=128, adds_per_second=rate,
                        pages={"GetCart": {"mean_ms": {"elapsed": wait}}},
                        tails_ms={"AddItem": [10, 11], "GetCart": [4, tail]})

        a = stage("A", 100, 10, 8)
        self.assertTrue(rp.compare(a, stage("B", 104, 8, 7))["passes"])
        self.assertFalse(rp.compare(a, stage("B", 104, 8, 9))["passes"])
        self.assertFalse(rp.compare(a, stage("B", 101, 8, 7))["passes"])
        self.assertFalse(rp.compare(a, stage("B", 104, 9.5, 7))["passes"])

    def test_guards_stop_only_the_current_generator(self):
        import read_run
        with patch.object(read_run, "guard", side_effect=RuntimeError), \
             patch.object(read_run.subprocess, "run") as call:
            with self.assertRaises(RuntimeError):
                read_run.guard_load()
            self.assertEqual(call.call_args.args[0],
                             ["docker", "rm", "-f", read_run.r.net + "load"])

    def test_wait_is_conditional(self):
        counters = {name: {"N": 10, "Mean": 1200} for name in
                    ("outcome", "head", "elapsed", "rows", "fetch")}
        for k in ("early", "needed", "eligible", "equal"):
            counters[k] = {"N": 0}
        counters["equal"]["N"] = 9
        counters["fetch"]["N"] = counters["rows"]["N"] = 1
        row = rp.classify("AddItem", counters, 10, "A")
        self.assertEqual(row["wait_ms"], 1.2)
        self.assertEqual(row["equal"], 9)
        counters["early"]["N"] = 1
        with self.assertRaises(ValueError):
            rp.classify("AddItem", counters, 10, "A")

    def test_pressure(self):
        self.assertFalse(rp.safe("MemAvailable: 524287 kB\nfull avg10=0.00", 20))
        self.assertFalse(rp.safe("MemAvailable: 824287 kB\nfull avg10=10.00", 20))
        self.assertFalse(rp.safe("MemAvailable: 824287 kB\nfull avg10=0.00", 11))
        self.assertTrue(rp.safe("MemAvailable: 824287 kB\nfull avg10=2.00", 13))

    def test_gate(self):
        def row(freq, wait):
            return dict(eligible=100, needed=freq, wait_ms=wait, budget_ms=1000)
        self.assertTrue(rp.qualifies([row(95, 30), row(99, 31)]))
        self.assertFalse(rp.qualifies([row(95, 29), row(99, 31)]))
        self.assertFalse(rp.qualifies([row(94, 30), row(99, 31)]))
        self.assertFalse(rp.qualifies([row(99, 31)]))
