import unittest

from partitioned import ready, moved


class Partitioned(unittest.TestCase):
    def test_needs_three_healthy_partitioned_samples(self):
        row = dict(full=True, roles={"a": [], "b": [], "c": []},
                   health="healthy", partitions=5,
                   moving=dict(in_queue_bytes=0, in_flight_bytes=0))
        self.assertTrue(ready([row]*3))
        for change in (dict(partitions=1), dict(partitions=None), dict(full=False),
                       dict(health="initializing"), dict(moving={})):
            self.assertFalse(ready([row, row | change, row]))

    def test_same_cart_key_must_change_owners(self):
        old = {"a": ["1", "2"], "b": ["1", "3"]}
        self.assertEqual(moved(old, {"a": ["2", "4"], "b": ["3", "1"]}, "4"), ["a"])
        with self.assertRaises(ValueError):
            moved(old, {"d": ["4", "1"]}, "4")

    def test_movement_requires_reads_and_written_data_and_stability(self):
        from partitioned_report import placement

        s = dict(roles={"4": ["storage"]}, health="healthy", full=True, time=20,
                 storage={"4": [123, 2]}, partitions=4,
                 moving=dict(in_queue_bytes=0, in_flight_bytes=0, total_written_bytes=0))
        copy = s | dict(moving=dict(in_flight_bytes=123))
        self.assertEqual(placement([copy, s, s, s], "4", ["key"]), (True, 20))
        self.assertEqual(placement([copy, s, s], "4", ["key"]), (True, None))
        for rows, keys in (([s]*3, ["key"]), ([copy, s], []),
                           ([copy | dict(storage={"4": [123, 0]})], ["key"])):
            self.assertEqual(placement(rows, "4", keys), (False, None))

    def test_retained_join_and_negative_checks(self):
        from contextlib import redirect_stdout
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from partitioned_report import report

        log = Path("raw/partitioned/join.log").read_text()
        with TemporaryDirectory() as tmp, redirect_stdout(None):
            path = Path(tmp, "join.log")
            path.write_text(log)
            report(path)
            for old, new in (("replay OK", "no replay"), ("durable OK", "incomplete"),
                             (" exit 0\nstable tail", " exit 99\nstable tail"),
                             ("final 50083", "final 50084"),
                             ("lag 1|1328|", "lag 1|1327|")):
                self.assertIn(old, log)
                path.write_text(log.replace(old, new))
                with self.assertRaises(AssertionError):
                    report(path)
