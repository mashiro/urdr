import unittest

from spot import schedule, verify_calls


class PairTest(unittest.TestCase):
    def test_counterbalanced(self):
        runs = schedule()
        self.assertEqual(len(runs), 4)
        self.assertEqual(
            {r[:3] for r in runs},
            {("base", 4, 2), ("tuned", 4, 2), ("tuned", 3, 2), ("tuned", 4, 1)},
        )
        for *_, levels in runs:
            self.assertEqual(levels, (128, 256, 32, 256, 128))

    def test_protocol(self):
        calls = {"LookupDecision": 11, "CommitDecision": 11, "ReadHistory": 20}
        verify_calls("tuned", calls, 10)
        with self.assertRaises(ValueError):
            verify_calls("base", calls, 10)
        calls["ReadHistory"] = 31
        verify_calls("base", calls, 10)
        with self.assertRaises(ValueError):
            verify_calls("tuned", calls, 10)
