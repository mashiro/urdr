import unittest
from subscriber_overlay import instrument
from pathlib import Path


class PrivateClient(unittest.TestCase):
    def test_dispatch(self):
        src = instrument(Path("../../cluster_client.go").read_text())
        self.assertIn("paired.PullPair(r.name, r.applyGrant)", src)
        self.assertEqual(src.count("c.Ack(ctx,"), 1)
        self.assertIn("n != len(records)", src)

    def test_serial(self):
        from pull_pair import group
        a = (0, 1, 2, 3, 4, 5)
        b = (0, 1, 6, 7, 8, 9)
        self.assertEqual(group({a, b}, 2), {(0, 1): [a, b]})
        with self.assertRaises(AssertionError):
            group({a, b}, 1)
        with self.assertRaises(AssertionError):
            group({a, (0, 1, 3, 4, 5, 6)}, 2)
