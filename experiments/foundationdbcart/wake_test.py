import unittest
from wake import shard, order, cost


class Trial(unittest.TestCase):
    def test_layout(self):
        self.assertEqual({shard(i) for i in range(1024)}, {47})
        self.assertEqual({shard(i) for i in range(1024, 1088)}, set(range(64)))
        self.assertEqual([shard(i) for i in range(2176, 2181)], [0, 1, 2, 3, 47])

    def test_reverse(self):
        cells = order()
        self.assertEqual(len(cells), 16)
        for group in "FR":
            arms = [arm for g, arm in cells if g == group]
            self.assertEqual(arms[:4], arms[7:3:-1])

    def test_cost(self):
        base = [100, 3060, 5, 8, 6, 8, 6, 8]
        self.assertTrue(cost(base, [105, *base[1:]]))
        for i in range(len(base)):
            worse = base.copy()
            worse[i] += -1 if i == 1 else 6
            self.assertFalse(cost(base, worse))

    def test_probe_order(self):
        from wake import check_probe
        # Shard 63 wraps directly to zero.
        row = dict(Position="s1.name.NjM6MQ", Other=[0, 2], Checked=3, Pending=0,
                   Unknown=1, GetNS=1, InspectNS=2)
        check_probe(row, True)
        for changes in (dict(Other=[2, 0]), dict(Checked=4), dict(Other=[0], Checked=9),
                        dict(Other=[0, 2, 3], Checked=4), dict(Other=[0, 66])):
            with self.assertRaises(AssertionError):
                check_probe({**row, **changes}, True)

    def test_early_wall_timer_disqualifies(self):
        from subscriber import timelines, event
        name = event.ARM+"0"
        samples = [[0, name, "", 0, 2, 30_000_002, 29_999_002, True]]
        stats = dict(Acks=0, Empty=1, Pulls=1, Scans=1, Gets=128, Checked=64)
        with self.assertRaises(AssertionError):
            timelines({}, samples, "0", 1, stats)
        rejected = []
        timelines({}, samples, "0", 1, stats, rejected_timers=rejected)
        self.assertEqual(rejected, [(0, 2, -1000)])
