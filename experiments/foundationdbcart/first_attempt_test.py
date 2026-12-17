import unittest
import first_attempt as first


class Timing(unittest.TestCase):
    def test_partition(self):
        self.assertEqual(first.parts(list(range(20)), 19), [1]*19)
        with self.assertRaises(AssertionError):
            first.parts([1, 3, 2], 1)
        with self.assertRaises(AssertionError):
            first.parts([1, 2], 2)

    def test_ties(self):
        self.assertEqual(first.slow([(10, 3), (10, 1), (9, 0)])[0], [(10, 1)])

    def test_control_order(self):
        plan = first.plan()
        self.assertEqual(len(plan), 32)
        self.assertEqual([x for x, on in plan if on], [x for x, on in plan if not on])
        for i in range(0, 32, 4):
            self.assertNotEqual(plan[i][1], plan[28-i][1])

    def test_retry(self):
        def mark(tag, *ticks):
            return dict(Tag=tag, T=ticks)
        tags = "execute L0 L1 L2 L3 H0 H1 H2 H3 C0 C1 tx".split()
        trace = [mark(tag, i) for i, tag in enumerate(tags, 2)]
        trace += [mark("future", 14, 15, 16, 17, 18, 1),
                  mark("tx", 21), mark("future", 22, 23, 24, 24, 25, 0),
                  mark("C2", 26), mark("C3", 27), mark("write", 0, 1, 28)]
        row = dict(retries=1, elapsed=28)
        spans, pending = first.decode(trace, row)
        self.assertEqual(sum(spans), 28)
        self.assertEqual(spans[-5:], [3, 4, 1, 1, 1])
        self.assertEqual(pending, [1, 0])
        with self.assertRaises(AssertionError):
            first.decode(trace, dict(retries=0, elapsed=28))
        with self.assertRaises(AssertionError):
            first.decode(trace[:3]+trace[4:], row)

    def test_stop_is_not_a_pass(self):
        from first_report import stopped
        prefix = "2026-12-14T09:17:17Z\nhostKiB 22699572\n51%\n3295944\n"
        with self.assertRaises(AssertionError):
            stopped((prefix+"avg10=0.94").splitlines())
        self.assertEqual(stopped(("old\n"+prefix+"avg10=5.94").splitlines()), ["old"])
