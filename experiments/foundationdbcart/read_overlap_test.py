import unittest

import read_overlap as r


class Reads(unittest.TestCase):
    def test_edges(self):
        spans = [0]*23
        spans[3:10] = [10, 30, 20, 999, 4, 40, 6]
        row = r.reads(7, spans)
        self.assertEqual(row.values(), (60, 50, 30, 40, 30, 10))
        self.assertEqual(row.adjusted(), (1109, 1059, 1079))

    def test_strict_and_same_id(self):
        rows = [(2, 3), (3, 3), (1, 4), (4, 2), (2, 2)]
        self.assertEqual(r.counts(rows, (2, 2)), [1, 1, 2, 1])
        self.assertEqual(r.quantile(range(1, 21), 95), 19)

    def test_rerank(self):
        rows = [r.Read(0, 120, 50, 50, 0, 0), r.Read(1, 101, 0, 0, 1, 1)]
        rows.extend(r.Read(i, 60, 0, 0, 0, 0) for i in range(2, 100))
        self.assertEqual(r.rank(rows, 0), (60, 101, 1, {0}))
        self.assertEqual(r.rank(rows, 1), (60, 70, 0, {1}))
        self.assertEqual(r.rank(rows, 2), (60, 70, 0, {1}))

    def test_simultaneous_handlers(self):
        self.assertEqual(r.intersection((10, 15), (8, 12)), 2)
        self.assertEqual(r.intersection((10, 15), (15, 18)), 0)
        self.assertEqual(r.intersection((10, 15), (5, 8)), 0)
