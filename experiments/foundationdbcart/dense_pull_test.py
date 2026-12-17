import unittest
from pathlib import Path

from dense_pull import failures, parse


class PullTest(unittest.TestCase):
    def test_thresholds(self):
        sub = dict(Gets=200, LagUS=[100, 200])
        full = dict(ID="w51200UF1", OK=100, Errors=0, ScheduledUS=[100, 200],
                    Names={"a": sub})
        window = dict(full, Names={"b": dict(Gets=100, LagUS=[85, 200])})
        self.assertEqual(failures(full, window), [])
        for field, value in (("OK", 99), ("Errors", 1), ("ScheduledUS", [80, 201])):
            self.assertTrue(failures(full, dict(window, **{field: value})))
        for field, value in (("Gets", 101), ("LagUS", [86, 100])):
            self.assertTrue(failures(full, dict(window, Names={
                "b": dict(window["Names"]["b"], **{field: value})})))

    def test_campaign(self):
        lines = Path("raw/profile-pull.log").read_text().splitlines()
        self.assertEqual(len(parse(lines)), 36)
        for prefix in ("REPLAY ", "AUDIT ", "ARM ", "PASS"):
            with self.assertRaises(ValueError):
                parse([line for line in lines if not line.startswith(prefix)])
        for field in ("Fallbacks", "Gets", "Acked", "ColdHalf"):
            with self.assertRaises(ValueError):
                parse([line.replace(f'"{field}":', f'"{field}":-1,"old":')
                       for line in lines])
