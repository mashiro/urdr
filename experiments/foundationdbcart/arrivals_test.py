import unittest

from arrivals import delivered, compare


class ArrivalTest(unittest.TestCase):
    def test_unserved_slots(self):
        full = dict(starts=8000, completed=8000, drops=0, lag99=2)
        self.assertTrue(delivered(full, 8000))
        for change in (dict(starts=7999), dict(completed=7999), dict(drops=1),
                       dict(lag99=21), dict(starts=8001)):
            self.assertFalse(delivered(full | change, 8000))

    def test_comparison(self):
        a = dict(valid=True, lag99=1, create=.10, tails=[100] * 6)
        b = a | dict(tails=[95, 95, 100, 100, 100, 106])
        self.assertEqual(compare(a, b), (False, False, True))
        self.assertEqual(compare(a, b | dict(tails=[95]*6)), (True, False, False))
        for change in (dict(valid=False), dict(create=.12), dict(lag99=7)):
            self.assertIsNone(compare(a, b | change))

    def test_costs(self):
        from arrivals import costs
        import json

        def sample(label, calls, ns):
            stats = dict(Calls=calls, Nanoseconds=ns)
            return label + " " + json.dumps(dict(apps=[dict(GetCart=stats)]))
        block = "\n".join([sample("before", 1, 4000000), sample("after", 3, 10000000),
                           'http {"GetCart":{"duration":[2,4.5]}}'])
        self.assertEqual(costs(block, "GetCart"), (3, 1.5))
        with self.assertRaises(ValueError):
            costs(block.replace("[2,", "[1,"), "GetCart")

    def test_saved_round(self):
        from contextlib import redirect_stdout
        from pathlib import Path
        from arrivals import report

        text = Path(__file__).with_name("raw").joinpath("arrivals.log").read_text()
        with redirect_stdout(None):
            report(text)
            for old, new in (('"drops":0', '"drops":1'), ("0 failed", "1 failed"),
                             ("|0\nwindow", "|1\nwindow"), ("arm B", "arm A")):
                with self.assertRaises(ValueError):
                    report(text.replace(old, new, 1))

    def test_threshold_failure_still_audited(self):
        from contextlib import ExitStack, redirect_stdout
        from unittest.mock import patch
        import local_commit as trial

        with ExitStack() as stack:
            stack.enter_context(redirect_stdout(None))
            for name in ("space", "role", "docker", "time.sleep"):
                stack.enter_context(patch("local_commit." + name))
            stack.enter_context(patch("local_commit.get", return_value={}))
            process = stack.enter_context(patch("local_commit.subprocess.Popen"))
            process.return_value.__enter__.return_value.returncode = 99
            audit = stack.enter_context(patch("local_commit.r.audit"))
            stack.enter_context(patch("local_commit.r.names", [trial.r.net + "api"]))
            self.assertEqual(trial.stage(0, 160, 64, 10, audit_failure=True), 99)
            audit.assert_called_once()
