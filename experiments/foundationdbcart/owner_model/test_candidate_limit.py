import unittest

from candidate_limit import Lane, drain, layouts


class CandidateLimit(unittest.TestCase):
    def test_dense(self):
        rows = layouts()["dense"]
        for adaptive, copies in [(False, 528), (True, 150)]:
            c = drain(rows, adaptive)
            self.assertEqual((c.pulls, c.acks, c.copies, c.previous),
                             (32, 32, copies, 31))
            self.assertEqual(c.probes, 4096)
            self.assertEqual(c.payload(1, 4096), (copies, copies, 31*4096, 32, 32))
        for mode in ("restart", "switch"):
            self.assertEqual(drain(rows, True, mode).copies, 528 if mode == "restart" else 177)

    def test_layouts(self):
        for name, rows in layouts().items():
            for mode in ("warm", "restart", "switch"):
                for adaptive in (False, True):
                    c = drain(rows, adaptive, mode)
                    self.assertEqual(c.ends[-1], len(rows))
                    self.assertEqual(c.pulls, c.acks)
                    self.assertTrue(all(i in c.ends for i, moved in enumerate(rows)
                                        if moved and i))
                    skipped = sum(not rows[i] for i in c.ends[:-1])
                    self.assertEqual(c.previous, len(rows) - 1 - skipped)
        self.assertEqual(drain(layouts()["alternating"], True).copies, 90)
        self.assertEqual(drain(layouts()["sparse"], True).pulls, 3)

    def test_copy_fault_after_committed_cut(self):
        for bad in range(1, 33):
            for adaptive in (False, True):
                lane = Lane([False, True] + [False]*31)
                lane.ack(lane.issue(adaptive))
                lane.bad = bad  # zero-based, introduced after first Ack
                if adaptive and bad >= 5:
                    self.assertEqual(lane.issue(adaptive), (1, 5))
                    lane.ack((1, 5))
                with self.assertRaises(ValueError):
                    lane.issue(adaptive)
                self.assertIsNone(lane.active)
                self.assertEqual(lane.after, 5 if adaptive and bad >= 5 else 1)

    def test_extra_grant_can_hide_missing_predecessor(self):
        for adaptive in (False, True):
            lane = Lane(layouts()["sparse"])
            lane.missing_previous = 12
            lane.ack(lane.issue(adaptive))
            if adaptive:
                lane.ack(lane.issue(True))
                self.assertEqual(lane.issue(True), (12, 32))
            else:
                with self.assertRaises(ValueError):
                    lane.issue(False)

    def test_active_overrides_hint(self):
        lane = Lane([False]*20)
        ticket = lane.issue(False)
        lane.rows.extend([True]*20)
        lane.cut["B"] = True
        self.assertEqual(lane.issue(True, "B"), (0, 20))
        with self.assertRaises(ValueError):
            lane.ack((0, 4))
        lane.bad = 19
        with self.assertRaises(ValueError):
            lane.issue(True)
        with self.assertRaises(ValueError):
            lane.ack(ticket)
        self.assertEqual((lane.after, lane.active), (0, ticket))
        lane.bad = None
        lane.ack(ticket)
        self.assertEqual(lane.issue(True, "B"), (20, 21))
        self.assertEqual(lane.cost.copies, 24)
