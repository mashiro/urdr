"""Enumerate two independent moves with one append on each side of each cut."""

from itertools import combinations
import unittest


def schedules():
    # Interleave two ordered triples. Each move includes freeze through activation.
    for a_steps in combinations(range(6), 3):
        logs = [[], []]
        step = [0, 0]
        for i in range(6):
            origin = 0 if i in a_steps else 1
            if step[origin] == 0:
                logs[origin].append((origin, 1))
            elif step[origin] == 2:
                logs[1 - origin].append((origin, 2))
            step[origin] += 1
        yield logs


def drain(logs, order, size, persist):
    checkpoints = [0, 0]
    receipts = set()
    while True:
        before = (len(receipts), sum(checkpoints))
        for lane in order:
            after = checkpoints[lane]
            batch = logs[lane][after:after + size]
            staged = receipts.copy()
            for stream, version in batch:
                if version == 2 and (stream, 1) not in staged:
                    if persist:
                        receipts = staged
                    break
                staged.add((stream, version))
            else:
                receipts = staged
                checkpoints[lane] += len(batch)
        if before == (len(receipts), sum(checkpoints)):
            return before


class LaneCycle(unittest.TestCase):
    def test_opposite_moves(self):
        layouts = set()
        for logs in schedules():
            layouts.add(tuple(tuple(log) for log in logs))
            for order in ((0, 1), (1, 0)):
                with self.subTest(logs=logs, order=order):
                    self.assertEqual(drain(logs, order, 2, False), (0, 0))
                    self.assertEqual(drain(logs, order, 2, True), (4, 4))
                    self.assertEqual(drain(logs, order, 1, False), (4, 4))
        # Both successors first would require a2 < z1 < z2 < a1 < a2.
        self.assertEqual(len(layouts), 3)


class GrantRetry(unittest.TestCase):
    def test_takeover(self):
        for logs in schedules():
            for order in ((0, 1), (1, 0)):
                with self.subTest(logs=logs, order=order):
                    self.assertEqual(replay(logs, order, "fixed"), (0, 6, 0, []))
                    result = replay(logs, order, "retry")
                    self.assertEqual(result[0], 4)
                    self.assertEqual(result[2], 4)
                    # A successor at the front stalls once more if polled
                    # before its predecessor, then delays the opposite tail.
                    extra = sum((2 - i) for i, lane in enumerate(order)
                                if logs[lane][0][1] == 2)
                    self.assertEqual(result[1], 6 + extra)
                    self.assertEqual(result[3][0], 1)
                    self.assertEqual(replay(logs, order, "single")[:3], (4, 4 + extra, 4))

    def test_two_events_per_decision(self):
        for layout in schedules():
            logs = [[(stream, 2 * decision - offset)
                     for stream, decision in lane for offset in (1, 0)]
                    for lane in layout]
            for order in ((0, 1), (1, 0)):
                with self.subTest(logs=logs, order=order):
                    retry = replay(logs, order, "retry")
                    self.assertEqual(retry[0], 8)
                    self.assertEqual(retry[3][0], 1)
                    whole = replay(logs, order, "decision")
                    self.assertEqual(whole[0], 8)
                    self.assertEqual(whole[3], [2, 4, 6, 8])


def boundary_size(page):
    # In this fixture only v2 has a predecessor in another cell.
    return next((i for i, (_, version) in enumerate(page)
                 if i and version == 2), len(page))


def replay(logs, order, policy):
    """One nonempty Pull per unfinished lane each round, after any expiry."""
    cursor = [0, 0]
    pending = [False, False]
    versions = [0, 0]
    visible = []
    pulls = 0
    for _ in range(3 if policy == "fixed" else 2 * sum(map(len, logs)) + 1):
        for lane in order:
            remaining = logs[lane][cursor[lane]:]
            if not remaining:
                continue
            pulls += 1
            if policy == "boundary":
                size = boundary_size(remaining[:32])
            else:
                size = {"fixed": 32, "retry": 1 if pending[lane] else 32,
                        "single": 1, "decision": 2}[policy]
            batch = remaining[:size]
            staged = versions.copy()
            for stream, version in batch:
                if staged[stream] + 1 != version:
                    pending[lane] = True
                    break
                staged[stream] = version
            else:
                versions = staged
                cursor[lane] += len(batch)
                pending[lane] = False
                visible.append(sum(versions))
        if sum(cursor) == sum(map(len, logs)):
            break
    return sum(cursor), pulls, len(visible), visible
