import unittest

import gateway_arrivals as g


class TestGateway(unittest.TestCase):
    def test_pool_calls_before_percentiles(self):
        self.assertEqual(g.stats([[1000000]*98, [2000000, 3000000]]), [100, 1.03, 1, 2])

    def test_counter_reset(self):
        with self.assertRaises(ValueError):
            g.delta([4, 6], [3, 11])

    def test_missing_gateway(self):
        with self.assertRaises(ValueError):
            g.delta([4, 6], [10])

    def test_durable_mismatch(self):
        with self.assertRaises(ValueError):
            g.verify([3, 5], 8, "durable OK events=7\n")

    def test_split(self):
        g.verify([3, 5], 8, "durable OK events=8\n")

    def test_compare(self):
        a = dict(lag=1, fraction=.1, read=3, lookup=1, history=1)
        self.assertTrue(g.compare(a, dict(a, read=2.8, lookup=.9, history=.9))[1])
        self.assertFalse(g.compare(a, dict(a, read=2.8, lookup=1, history=.9))[1])
        with self.assertRaises(ValueError):
            g.compare(a, dict(a, lag=7))

    def test_window_only(self):
        a = [{"op": {"Calls": 2}}, {}]
        b = [{"op": {"Calls": 3, "Samples": [100, 100, 0]}},
             {"op": {"Calls": 1, "Samples": [2000000]}}]
        self.assertEqual(g.measure(a, b, ["op"]), {"op": [2, 1, 2, 2]})

    def test_command(self):
        cmd = g.command(0, 200, 20)
        for arg in ("--pull=never", "--no-usage-report", "APP_IPS=api0 api1",
                    "COMMAND_IDS=1", "RATE=200", "VUS=64", "DURATION=20s"):
            self.assertIn(arg, cmd)
        self.assertEqual(cmd[cmd.index("--network")+1], g.r.net)
        self.assertNotIn("-p", cmd)

    def test_saved_results(self):
        from contextlib import redirect_stdout
        from pathlib import Path
        with redirect_stdout(None):
            g.report(Path("raw/gateway-ABBA.log").read_text())
            with self.assertRaises((ValueError, AssertionError)):
                g.report(Path("raw/gateway-stopped.log").read_text())
