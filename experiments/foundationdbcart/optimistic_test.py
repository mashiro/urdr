"""Check the trial gates against the retained run."""

from pathlib import Path
import unittest
from contextlib import redirect_stdout

from optimistic_report import pair, report


class OptimisticTest(unittest.TestCase):
    def test_thresholds(self):
        a = (100, 128, [1, 2])
        self.assertTrue(pair(a, (103, 128, [1, 2]))[1])
        self.assertFalse(pair(a, (102, 128, [1, 2]))[1])
        self.assertFalse(pair(a, (110, 128, [1, 2.01]))[1])
        self.assertTrue(pair((100, 32, [1]), (97, 32, [1]))[1])

    def test_series(self):
        text = Path("raw/optimistic.log").read_text()
        with redirect_stdout(None):
            report(text)
            for broken in (text.replace("arm B", "arm A", 1),
                           text.replace("0 failed", "1 failed", 1),
                           text.replace("|0\nwindow", "|1\nwindow", 1)):
                with self.assertRaises(ValueError):
                    report(broken)
