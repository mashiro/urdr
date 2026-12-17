import unittest

import live_recovery as live


class Recovery(unittest.TestCase):
    def test_gate(self):
        good = {k: 1 for k in live.LIMITS}
        self.assertTrue(live.tolerant([good]*3))
        for bad in ({}, None, good | {live.LIMITS[0]: 0}, good | {live.LIMITS[1]: 0}):
            self.assertFalse(live.tolerant([good, bad, good]))

    def test_ownership(self):
        self.assertTrue(live.owned("abc", "abc", {"trial": "x"}, "x"))
        self.assertFalse(live.owned("abc", "ab", {"trial": "x"}, "x"))
        self.assertFalse(live.owned("abc", "abc", {}, "x"))

    def test_gap_and_unknown(self):
        rows = [(1, 2, "ok"), (3, 6, "timeout"), (4, 7, "ok")]
        self.assertEqual(live.window(rows, 5, 9), (0, 2, 1, 5))

    def test_key(self):
        key = "02650002" + "61"*32 + "001501"
        self.assertEqual(live.cart_for({key: ["a","b"]}, "b"), "a"*32)
        self.assertIsNone(live.cart_for({key: ["a","b"]}, "c"))

    def test_receipt_order_and_duplicates(self):
        rows = ["live-1|1", "live-10|1"]
        self.assertEqual(live.receipt_ids(rows), {"live-1", "live-10"})
        for bad in (rows + rows, ["live-1|2"]):
            with self.assertRaises(AssertionError):
                live.receipt_ids(bad)


class Evidence(unittest.TestCase):
    def test_recorded_attempts(self):
        import ast
        import json
        from pathlib import Path

        for name in ("trial", "repeat"):
            with self.subTest(name=name):
                path = Path(__file__).parent / "raw" / "live-recovery" / (name + ".log")
                lines = path.read_text().splitlines()

                def records(prefix):
                    return [line.removeprefix(prefix) for line in lines if line.startswith(prefix)]

                starts = {k: float(t) for t, k in (s.split() for s in records("start "))}
                ends = {k: (float(t), status, json.loads(reply))
                        for t, k, status, reply in (s.split(maxsplit=3) for s in records("end "))}
                self.assertEqual(len(starts), 100)
                self.assertEqual(starts.keys(), ends.keys())
                self.assertEqual(len(records("end ")), len(starts))
                kill = float(records("kill ")[0].split()[0])
                restart = float(records("restart ")[0])
                rows = [(starts[k], t, status) for k, (t, status, _) in ends.items()]
                windows = [live.window(rows, a, b)
                           for a, b in [(0, kill), (kill, restart), (restart, float("inf"))]]
                self.assertEqual(windows, [ast.literal_eval(s.split(maxsplit=2)[2])
                                           for s in records("window ")])
                committed = live.receipt_ids(ast.literal_eval(records("receipts ")[0]))
                self.assertEqual(committed, {k for k, (_, s, _) in ends.items() if s == "ok"})
                audits = [int(v) for v in records("durable OK events=")]
                self.assertEqual(audits, [36864 + len(committed)] * (1 if name == "trial" else 2))
                if name == "trial":
                    self.assertIn("AssertionError", lines)
                    self.assertEqual(records("replay "), [])
                    continue
                expected = {k: body for k, (t, status, body) in ends.items()
                            if t < kill and status == "ok"}
                actual = {k: json.loads(body) for k, body in
                          (s.split(maxsplit=1) for s in records("replay "))}
                self.assertTrue(expected)
                self.assertEqual(actual, expected)
                self.assertEqual(records("latest "), [f"{i} {8+len(committed)}" for i in range(2)])
                self.assertTrue(records("verified "))
