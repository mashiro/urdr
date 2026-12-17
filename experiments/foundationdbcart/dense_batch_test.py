import unittest
from pathlib import Path

from dense_batch import parse, reduction, passes, comparisons


class BatchTest(unittest.TestCase):
    def test_gate(self):
        direct = dict(OK=100, Errors=0, ScheduledUS=[100, 200])
        grouped = dict(direct, ScheduledUS=[85, 150])
        self.assertEqual(reduction(direct, grouped), 15)
        self.assertTrue(passes(direct, grouped))
        self.assertFalse(passes(direct, dict(grouped, OK=99)))
        self.assertFalse(passes(direct, dict(grouped, Errors=1)))
        self.assertFalse(passes(direct, dict(grouped, ScheduledUS=[86, 90])))

    def test_width_order(self):
        rows = [{"ID": mode} for mode in ("HD1", "HS1", "HB1", "HB1", "HS1", "HD1")]
        pairs = [(a["ID"], b["ID"]) for a, b in comparisons(rows, True)]
        self.assertEqual(pairs, [("HD1", "HS1"), ("HD1", "HB1"), ("HS1", "HB1")] * 2)

    def test_width_campaign(self):
        lines = Path("raw/profile-width.log").read_text().splitlines()
        arms = parse(lines, True)
        self.assertEqual(len(arms), 24)
        serial = next(a for a in arms if a["ID"].endswith("HS1"))
        ok = serial["OK"]
        # Preserve command count but combine two singletons.
        bad = [line.replace(f'"Widths":[0,{ok},0,', f'"Widths":[0,{ok-2},1,')
               if serial["ID"] in line else line for line in lines]
        with self.assertRaises(ValueError):
            parse(bad, True)
        for prefix in ("AUDIT ", "REPLAY ", "ARM ", "PASS"):
            with self.assertRaises(ValueError):
                parse([line for line in lines if not line.startswith(prefix)], True)

    def test_campaign(self):
        lines = Path("raw/profile-batch-final.log").read_text().splitlines()
        self.assertEqual(len(parse(lines)), 32)
        for prefix in ("AUDIT ", "REPLAY ", "ARM ", "PASS"):
            with self.assertRaises(ValueError):
                parse([line for line in lines if not line.startswith(prefix)])
        for field in ("Conflicts", "Acked", "Attempts"):
            with self.assertRaises(ValueError):
                parse([line.replace(f'"{field}":', f'"{field}":-1,"old":') for line in lines])
        with self.assertRaises(ValueError):
            parse([line.replace('"Widths":[0,', '"Widths":[1,') for line in lines])
