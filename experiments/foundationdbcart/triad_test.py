import unittest
from triad import owner, estimate, validate_model


class Triad(unittest.TestCase):
    def test_budget(self):
        self.assertLess(estimate(55*60), 1.23)
        self.assertGreater(estimate(3*3600), 2.5)

    def test_placement(self):
        peers = ["a", "b", "c"]
        sample = {str(i): ["x", ["a", "c"]] for i in range(48)}
        self.assertEqual(owner(peers, sample), 2)
        for bad in (["a", "a"], ["a"], ["a", "d"]):
            sample["0"][1] = bad
            with self.assertRaises(ValueError):
                owner(peers, sample)

    def test_model(self):
        with self.assertRaises(ValueError):
            validate_model([], 4)

    def test_complete_model(self):
        rows = [dict(Workload=name, Pair=i+1, Layout=arm, Workers=4, Commands=4096,
                     Success=4096, Errors=0, Unknown=0, Audit="pass")
                for name in ("uniform", "shard") for i in range(4)
                for arm in ("AB", "BA")[i % 2]]
        validate_model(rows, 4)
        for change in (dict(Unknown=1), dict(Errors=1), dict(Success=4095),
                       dict(Audit="missing"), dict(Workers=16), dict(Layout="B")):
            with self.assertRaises(ValueError):
                validate_model([dict(rows[0], **change)] + rows[1:], 4)
