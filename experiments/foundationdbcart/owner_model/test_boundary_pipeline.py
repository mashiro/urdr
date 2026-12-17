"""First-issue dependency counts for distinct second versions in one lane."""

from collections import Counter
import unittest


def drain(incoming, first, width):
    cost = Counter()
    after = 0
    while after < len(incoming):
        cost["copies"] += len(incoming) - after
        cost["grants"] += 1
        cursor = after + 1
        batch = first
        while cursor < len(incoming):
            stop = min(cursor + batch, len(incoming))
            cost["gets"] += stop - cursor
            cost["waves"] += 1
            for i in range(cursor, stop):
                cost["waits"] += 1
                if incoming[i]:
                    cursor = i
                    break
            else:
                cursor = stop
                batch = width
                continue
            break
        after = cursor
    return cost


class Pipeline(unittest.TestCase):
    def test_suffix(self):
        for n in range(32):
            rows = [False] * (32 - n) + [True] * n
            serial = drain(rows, 1, 1)
            eager = drain(rows, 31, 31)
            bounded = drain(rows, 1, 4)
            copies = 32 + n * (n + 1) // 2
            for cost in (serial, eager, bounded):
                self.assertEqual(cost["copies"], copies)
                self.assertEqual(cost["grants"], n + 1)
                self.assertEqual(cost["waits"], 31)
            self.assertEqual(serial["gets"], 31)
            self.assertEqual(eager["gets"], copies - n - 1)
            k = min(31, 32 - n)
            windows = (k + 2) // 4
            self.assertEqual(bounded["gets"], min(31, 1 + 4 * windows) + 31 - k)
            self.assertEqual(bounded["waves"], 1 + windows + 31 - k)

    def test_every_other_record(self):
        rows = [i % 2 == 0 for i in range(32)]
        serial = drain(rows, 1, 1)
        bounded = drain(rows, 1, 4)
        self.assertEqual(bounded["waves"], serial["waves"])
        self.assertEqual(bounded["gets"], 74)
        self.assertEqual(bounded["waits"], 31)
