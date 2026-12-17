"""Classify predecessor reads in fixed pages of distinct second versions."""

import itertools
import unittest

from candidate_limit import Lane, drain, layouts


class LeadingHistory(unittest.TestCase):
    def test_fault_coverage(self):
        # An incoming lead after a cut was checked on the preceding Pull.
        # Page or tail exhaustion creates a new lead without that observation.
        for rows in itertools.product((False, True), repeat=7):
            for tail in range(1, len(rows) + 1):
                for bad in range(len(rows)):
                    lane = Lane(rows[:tail])
                    lane.missing_previous = bad
                    unseen = bad in (0, tail)
                    try:
                        for end in (tail, len(rows)):
                            lane.rows = rows[:end]
                            while lane.after < end:
                                ticket = lane.issue(False)
                                self.assertEqual(lane.issue(False), ticket)
                                lane.ack(ticket)
                    except ValueError as error:
                        self.assertEqual(str(error), "missing predecessor")
                        self.assertFalse(unseen)
                        self.assertLess(lane.after, bad)
                    else:
                        self.assertTrue(unseen)
                        self.assertEqual(lane.after, len(rows))

    def test_full_pages(self):
        for bad in range(65):
            lane = Lane([False] * 65)
            lane.missing_previous = bad
            if bad % 32:
                with self.assertRaisesRegex(ValueError, "missing predecessor"):
                    while lane.after < 65:
                        lane.ack(lane.issue(False))
                self.assertEqual(lane.after, bad // 32 * 32)
            else:
                while lane.after < 65:
                    lane.ack(lane.issue(False))
                self.assertEqual(lane.cost.ends, [32, 64, 65])

    def test_fresh_lead_cost(self):
        for name, rows in layouts().items():
            cost = drain(rows, False)
            # Inspecting each leading second version repeats earlier cut reads.
            self.assertEqual(cost.previous + cost.pulls, len(rows) + sum(rows[1:]), name)
