import unittest
from pathlib import Path

from dense_profile import parse


class ProfileTest(unittest.TestCase):
    def test_truncated(self):
        with self.assertRaises(ValueError):
            parse(["PASS"])

    def test_saved(self):
        lines = Path("raw/profile-campaign.log").read_text().splitlines()
        self.assertEqual(len(parse(lines)), 16)
        for prefix in ("AUDIT ", "ARM ", "RESOURCE "):
            with self.assertRaises(ValueError):
                parse([line for line in lines if not line.startswith(prefix)])
        with self.assertRaises(ValueError):
            parse([line.replace('"Failures":0', '"Failures":1') for line in lines])
