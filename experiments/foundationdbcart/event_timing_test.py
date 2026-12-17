import unittest
from event_timing import split_tail, decode, order

class EventTest(unittest.TestCase):
    def setUp(self):
        self.rows = [["slot", 0], ["write", 1000, 1010, 7100, "p", 6100],
                     ["tx", 1100, 1300, 1500, 1020, "lost"],
                     ["tx", 3000, 4300, 7000, 0, "p"]]
        for name in ["a12801YF20", "a12801YF21"]:
            self.rows.extend([["pull", name, "p", 4, 3100, 6500],
                              ["sql", name, "p", 7000, 7500],
                              ["ack", name, "p", 8000, 9000]])

    def test_overlap(self):
        r = decode(self.rows)
        self.assertEqual(r["write"], [10, 90, 400, 1500, 1300, 2700, 100])
        self.assertEqual(r["0"], [3000, -3900, 3400, 500, 500, 500, 1000])
        self.assertEqual(sum(r["1"]), 5000)

    def test_missing_duplicate_mismatch(self):
        for bad in [self.rows[:-1], self.rows + self.rows[-1:],
                    self.rows[:2] + self.rows[2:3] * 2 + self.rows[3:], self.rows[:3] + self.rows[4:]]:
            with self.assertRaises(AssertionError):
                decode(bad)
        self.rows[-2][2] = "wrong"
        with self.assertRaises(AssertionError):
            decode(self.rows)

    def test_rank(self):
        self.assertEqual(split_tail(list(range(101)))[0], [100, 99])

    def test_design(self):
        self.assertEqual(order(), "F0 F1 R0 R1 R1 R0 F1 F0 R0 R1 F0 F1 F1 F0 R1 R0".split())

    def test_previous_batches(self):
        from event_timing import occupied
        batches = [(1, 2, 3, 4, 5, 7), (9, 10, 11, 12, 13, 14)]
        self.assertEqual(occupied(3, 18, batches), [1, 2, 3, 3, 6])
        self.assertEqual(occupied(19, 18, batches), [0]*5)

    def test_turns(self):
        from event_timing import turns
        batches = [(1,), (3,), (4,), (6,)]
        self.assertEqual(turns(1, 6, batches), 2)
        self.assertEqual(turns(7, 6, batches), 0)

    def test_rejected_prefix_still_reports_complete_trials(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from pathlib import Path
        from event_timing import campaign

        output = StringIO()
        with self.assertRaises(SystemExit) as result, redirect_stdout(output):
            campaign(Path(__file__).parent / "raw/profile-event.log")
        self.assertEqual(result.exception.code, 1)
        report = output.getvalue()
        self.assertIn("DIAGNOSTIC ONLY, complete False timing failures [1]", report)
        self.assertEqual(report.count("\nMATCH "), 3)
        self.assertIn("WAIT 5 U 0 c000106141 63 656915 24899", report)
        self.assertIn("TOP 4 H write c000146986 s1.YTEyODAxWUYy.MDoxNTUy 0", report)

    def test_stop_during_first_score(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from pathlib import Path
        from event_timing import campaign

        output = StringIO()
        with self.assertRaises(SystemExit) as result, redirect_stdout(output):
            campaign(Path(__file__).parent / "raw/profile-event-repeat.log")
        self.assertEqual(result.exception.code, 1)
        self.assertIn("UNFINISHED F0", output.getvalue())
        self.assertNotIn("RESULT ", output.getvalue())

    def test_preserve_negative_schedule_only_for_diagnostics(self):
        self.rows[1][1] = 1020
        with self.assertRaises(AssertionError):
            decode(self.rows)
        rejected = []
        row = decode(self.rows, rejected)
        self.assertEqual(rejected, [(0, -10)])
        self.assertEqual(row["write"][0], -10)
        self.rows[2][1] = 1000
        with self.assertRaises(AssertionError):
            decode(self.rows, rejected)
