import unittest

from lane_probe import score, join


class Probe(unittest.TestCase):
    def test_boundaries(self):
        # Current lane is excluded. The next call can be empty.
        calls = [(5, 1, {2, 3}), (6, None, set()), (8, 2, {1, 3}), (9, 3, set())]
        waits = [(5, 8, 2), (3, 5, 1), (4, 9, 3)]
        self.assertEqual(score(calls, waits, waits, 2),
                         (2, 2, 1, 1, 2, 2, 1, 1))

    def test_name_and_position(self):
        rows = [dict(Name=n, Position="p") for n in "ab"]
        self.assertEqual(join(rows, [("a", "p"),("b", "p")])["a", "p"], rows[0])
        for bad in (rows[:1], rows+rows[:1], rows[::-1]+[dict(Name="c", Position="p")]):
            with self.assertRaises(AssertionError):
                join(bad, [("a", "p"),("b", "p")])
