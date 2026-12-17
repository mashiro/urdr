import unittest

from online import settled


class Placement(unittest.TestCase):
    def test_requires_positive_evidence(self):
        sample = dict(roles={"4": ["storage"]}, full=True, health="healthy",
                      moving={"in_queue_bytes": 0, "in_flight_bytes": 0})
        self.assertTrue(settled([sample]*3))
        self.assertFalse(settled([sample]*2))
        for change in (dict(full=False), dict(roles={}), dict(health="unknown"),
                       dict(moving={}), dict(moving={"in_queue_bytes": 0, "in_flight_bytes": 9})):
            self.assertFalse(settled([sample, sample | change, sample]))

    def test_does_not_infer_movement_from_membership(self):
        from online_report import evidence

        s = dict(moving={"total_written_bytes": 100}, storage={"db4": [0, 0, 0, "a"]})
        busy = s | dict(storage={"db4": [101, 8, 10, "a"]})
        self.assertFalse(evidence([s, busy], "db4"))
        self.assertFalse(evidence([s, busy | dict(moving={"total_written_bytes": 1})], "db4"))
        self.assertTrue(evidence([s, busy | dict(moving={"in_flight_bytes": 99})], "db4"))
        self.assertTrue(evidence([s, busy | dict(moving={"total_written_bytes": 200})], "db4"))
        self.assertFalse(evidence([s, s | dict(moving={"in_flight_bytes": 99})], "db4"))

    def test_missing_query_counters_are_inconclusive(self):
        from online_report import evidence

        s = dict(moving={"in_flight_bytes": 1}, storage={"db4": [100, None, None, "a"]})
        self.assertFalse(evidence([s], "db4"))

    def test_incomplete_samples_cannot_establish_stability(self):
        sample = dict(roles={}, full=True, health="healthy",
                      moving={"in_queue_bytes": 0, "in_flight_bytes": 0})
        self.assertFalse(settled([sample]*3))

    def test_report_rejects_missing_work_even_with_exit_zero(self):
        import tempfile
        from pathlib import Path
        from contextlib import redirect_stdout
        from online_report import report

        log = Path("raw/online/control1.log").read_text()
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(None):
            path = Path(tmp, "control1.log")
            path.write_text(log)
            report(path)
            for old, new in [('"count":6000', '"count":5999'), ('replay OK', ''),
                             ('durable OK events=', 'incomplete events=')]:
                path.write_text(log.replace(old, new))
                with self.assertRaises(AssertionError):
                    report(path)

    def test_missed_starts_fail_arrivals_without_losing_audit(self):
        from contextlib import redirect_stdout
        from pathlib import Path
        from online_report import report

        with redirect_stdout(None):
            self.assertIsNone(report(Path("raw/online/join1.log")))

    def test_gateway_undercount_is_separate_from_missing_durable_event(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from pathlib import Path
        from online_report import report

        output = StringIO()
        with redirect_stdout(output):
            report(Path("raw/online/join2.log"))
        self.assertIn("gateway undercount 1", output.getvalue())
