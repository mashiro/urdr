import contextlib
import io
import unittest
from pathlib import Path

from history import check_order, cpu, process, seed_count


class HistoryTest(unittest.TestCase):
    def test_order(self):
        check_order("FRRFRFFR")
        for order in ("FRFRFRFR", "FRRF", "FRRFRFRF"):
            with self.assertRaises(ValueError):
                check_order(order)

    def test_seed(self):
        self.assertEqual(seed_count([10000]*4), 40000)
        for counts in ([9000]*4, [11000]*4):
            with self.assertRaises(ValueError):
                seed_count(counts)

    def test_cpu(self):
        self.assertEqual(cpu([10, 3, 4, 5], [20, 5, 7, 14]), (10, 20000, 30000, 9))
        with self.assertRaises(AssertionError):
            cpu([10, 3, 4, 5], [20, 2, 7, 14])

    def test_saved_trial(self):
        raw = Path(__file__).with_name("raw") / "profile-history.log"
        lines = raw.read_text().split("GROUP F")[1].split("GROUP R")[0].splitlines()
        with contextlib.redirect_stdout(io.StringIO()):
            process(lines, "F", 0)
            for prefix in ("STATE process ready", "AUDIT a12800YF20",
                           "BIN a12800YF2 2 ", "BIN a12801YF2 1 ", "REPLAY a12801YF2", "PASS"):
                with self.subTest(prefix=prefix), self.assertRaises((AssertionError, KeyError)):
                    process([s for s in lines if not s.startswith(prefix)], "F", 0)
