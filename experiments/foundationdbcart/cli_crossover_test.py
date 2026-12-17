"""Replay the two CLI allocations using only the redacted records."""
import json
from pathlib import Path
import unittest

from capacity_report import read, summarize, stages, audit

root = Path("raw/cli-crossover")


def scored(phase, width):
    folder = root / "second"
    log = read(folder, phase + ".log")
    seed = json.loads(read(folder, phase + "-seed").split("SEEDED ")[1].splitlines()[0])
    assert len(seed) == 64 and sum(seed) == 65536
    assert audit(log, [64]) is None
    row, = stages(log)
    hosts = [[json.loads(s) for s in read(folder, f"{phase}-stats{i}").splitlines()]
             for i in range(3)]
    durable = json.loads(log.split("DURABLE ")[1].splitlines()[0])
    # summarize uses a two/three prefix to determine the intended width.
    result = summarize(row, "two" if width == 2 else "three", log, hosts, False, durable)
    result["block"] = phase
    return result


class Crossover(unittest.TestCase):
    def test_audits_and_real_owners(self):
        for phase, width, owners in (("earlytwo", 2, {1, 2}), ("earlythree", 3, {0, 1})):
            row = scored(phase, width)
            self.assertTrue(row["replicated"])
            self.assertEqual(row["qualified"], width == 2)
            self.assertEqual(set(row["storage"]), owners)
            self.assertTrue(all(min(values) > 0 for values in row["storage"].values()))
