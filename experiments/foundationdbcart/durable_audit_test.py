import unittest
from unittest.mock import patch

from durable_audit import post_load, verdict


class VerdictTest(unittest.TestCase):
    def test_threshold_survives_audit(self):
        self.assertEqual(verdict(99, 0, "durable OK events=1", 0), 99)
        self.assertEqual(verdict(99, 1, "", 0), 99)

    def test_partial(self):
        self.assertNotEqual(verdict(0, 0, "", 0), 0)
        self.assertNotEqual(verdict(0, 1, "durable OK events=1", 1), 0)
        self.assertNotEqual(verdict(0, 0, "durable OK events=1\ndurable OK events=1", 1), 0)

    def test_audit_unavailable(self):
        with patch("durable_audit.audit", side_effect=RuntimeError("unavailable")):
            self.assertEqual(post_load(99), 99)
            with self.assertRaises(RuntimeError):
                post_load(0)

    def test_undercount(self):
        with patch("builtins.print") as log:
            self.assertEqual(verdict(0, 0, "durable OK events=1", 0), 0)
            log.assert_called_once_with("gateway events", 0, "undercount", 1, "overcount", 0)
