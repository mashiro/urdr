import unittest

import write_tail as study


class StudyTest(unittest.TestCase):
    def test_multiple_conflicts(self):
        raw = [["slot", 2], ["tx", 10, 20, 40, 1020, ""],
               ["tx", 80, 90, 120, 1020, ""], ["tx", 160, 170, 200, 0, "p"]]
        row = dict(write=[-2, 12, 70, 80, 10, 30, 1], retries=2,
                   elapsed=203, skew=-2, slot=2)
        r = study.measure(row, raw)
        self.assertEqual(r.parts, (-2, 12, 10, 20, 80, 80, 1))
        self.assertEqual(r.extra, 160)
        self.assertEqual(r.first, 30)

    def test_boundary(self):
        rows = [study.Write(i, 100000, 0, (0,)*7) for i in range(98)]
        rows += [study.Write(i, 200999, 1, (0, 0, 0, 0, 100000, 0, 0))
                 for i in (99, 98)]
        self.assertEqual(study.split(rows)[0][0].slot, 98)
        self.assertEqual(study.crossings(rows, 100), (2, 2, 1, 100))
        self.assertEqual(study.crossings(rows, 200), (0, 0, 0, 200))
        rows.append(rows[0])
        self.assertEqual(len(study.split(rows)[0]), 2)

    def test_reversal(self):
        self.assertEqual(study.blocks("wake", 4), [(0, 1), (0, 2), (0, 3), (2, 3)])
        self.assertEqual(study.blocks("pullpair", 2), [(2, 3)])
        self.assertEqual(study.blocks("pullpair", 1), [(0, 1)])

    def test_equal_crossings_are_distinct(self):
        rows = [study.Write(i, 100000, 0, (0,)*7) for i in range(97)]
        rows += [study.Write(i, 201000, 1, (0, 0, 0, 0, 101000, 0, 0))
                 for i in range(97, 100)]
        self.assertEqual(study.crossings(rows, 100), (3, 3, 2, 201))

    def test_summary_uses_trial_shares(self):
        rows = [study.Write(0, 100, 1, (0, 10, 5, 15, 20, 50, 0)),
                study.Write(1, 50, 0, (0, 10, 10, 30, 0, 0, 0))]
        self.assertEqual(study.shares(rows), (50, 100*70/150, 40, 100*20/150))
