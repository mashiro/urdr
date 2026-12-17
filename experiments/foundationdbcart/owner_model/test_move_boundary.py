"""Compare grant dependencies with serializations of legal moves."""

from collections import Counter
from graphlib import CycleError, TopologicalSorter
from itertools import permutations
import unittest

from test_lane_cycle import boundary_size, replay, schedules


def ring():
    logs = [[], [], []]
    steps = [0] * 3

    def visit():
        if sum(steps) == 9:
            yield tuple(map(tuple, logs))
        for stream, step in enumerate(steps):
            if step == 3:
                continue
            lane = logs[(stream + (step == 2)) % 3]
            if step != 1:
                lane.append((stream, 1 if step == 0 else 2))
            steps[stream] += 1
            yield from visit()
            steps[stream] -= 1
            if step != 1:
                lane.pop()

    yield from visit()


def grants(logs):
    pages = []
    for lane in logs:
        batches = []
        while lane:
            n = boundary_size(lane[:32])
            batches.append(lane[:n])
            lane = lane[n:]
        pages.append(batches)
    return pages


def acyclic(pages):
    graph = TopologicalSorter()
    owners = {event: (i, j) for i, lane in enumerate(pages)
              for j, page in enumerate(lane) for event in page}
    for i, lane in enumerate(pages):
        for j, page in enumerate(lane):
            node = (i, j)
            graph.add(node)
            if j:
                graph.add(node, (i, j - 1))
            for stream, version in page:
                if version > 1:
                    prev = owners[stream, version - 1]
                    if prev != node:
                        graph.add(node, prev)
    try:
        graph.prepare()
    except CycleError:
        return False
    return True


class MoveBoundary(unittest.TestCase):
    def test_ring(self):
        layouts = Counter(ring())
        self.assertEqual(sum(layouts.values()), 1680)
        # The only missing layout puts every successor first.
        self.assertEqual(len(layouts), 7)
        for logs in layouts:
            self.assertFalse(acyclic([[lane] for lane in logs]))
            self.assertTrue(acyclic(grants(logs)), logs)
        impossible = [(((i - 1) % 3, 2), (i, 1)) for i in range(3)]
        self.assertNotIn(tuple(impossible), layouts)
        self.assertFalse(acyclic([[[event] for event in lane] for lane in impossible]))

    def test_cost(self):
        counts = Counter()
        totals = Counter()
        surplus = 0
        for logs in schedules():
            pages = grants(logs)
            self.assertTrue(acyclic(pages), logs)
            self.assertFalse(acyclic([[lane] for lane in logs]))
            # Try every single cut. One is sufficient, but the side matters.
            self.assertTrue(any(acyclic([[[e] for e in lane] if i == cut else [lane]
                                         for i, lane in enumerate(logs)])
                                for cut in range(2)))
            for order in permutations(range(2)):
                surplus += sum(map(len, pages)) - 3
                for policy in ("retry", "single", "boundary"):
                    done, pulls, acks, _ = replay(logs, order, policy)
                    self.assertEqual(done, 4)
                    totals[policy] += pulls + acks
                result = replay(logs, order, "boundary")
                self.assertEqual(result[0], 4)
                counts[result[1:3]] += 1
        self.assertEqual(surplus, 36)
        self.assertEqual(totals, {"retry": 406, "single": 326, "boundary": 314})
        self.assertEqual(counts, {(4, 4): 36, (3, 3): 2, (4, 3): 2})
