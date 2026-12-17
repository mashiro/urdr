import unittest
from settled import status_fields


class Status(unittest.TestCase):
    def test_missing(self):
        self.assertFalse(status_fields({})["ready"])

    def test_availability_alone(self):
        status = {"client": {"database_status": {"available": True}},
                  "cluster": {"full_replication": True, "data": {}}}
        data = status["cluster"]["data"]
        data["state"] = {"healthy": False, "name": "initializing"}
        self.assertTrue(status_fields(status)["available"])
        self.assertFalse(status_fields(status)["ready"])

    def test_age(self):
        from settled import check_time
        check_time(12.5, 12.25, .25)
        for observation in (11.99, 12.51, float("nan")):
            with self.assertRaises(ValueError):
                check_time(observation, 12.25, .25)

    def test_ready(self):
        status = {"client": {"database_status": {"available": True}},
                  "cluster": {"full_replication": True, "data": {
                      "state": {"name": "healthy", "healthy": True},
                      "moving_data": {"in_queue_bytes": 0, "in_flight_bytes": 0}}}}
        self.assertTrue(status_fields(status)["ready"])
        moving = status["cluster"]["data"]["moving_data"]
        for key in list(moving):
            moving[key] = 1
            self.assertFalse(status_fields(status)["ready"])
            del moving[key]
            self.assertFalse(status_fields(status)["ready"])
            moving[key] = 0
        status["cluster"]["full_replication"] = False
        self.assertFalse(status_fields(status)["ready"])

    def test_gap(self):
        from settled import gap
        self.assertEqual(gap(10_000_000, 17_035_000), 7.035)
        with self.assertRaises(ValueError):
            gap(10_000_000, 18_000_000)

    def test_unsuitable(self):
        from settled import verify_status
        for bad in ([], ["STATUS pre0 30000 30100 {}"]):
            with self.assertRaises(ValueError):
                verify_status(bad, 38)

    def test_missing_start(self):
        from settled import timing
        with self.assertRaises(ValueError):
            timing(["AGE a12800YF2 50000 12000", "AGE a12801YF2 63250 20000"], 50)

    def test_missing_pressure(self):
        from settled import monitor
        from pathlib import Path
        raw = Path(__file__).with_name("raw") / "profile-dd-survey.monitor"
        lines = raw.read_text().splitlines()
        monitor(lines)
        with self.assertRaises(AssertionError):
            monitor([s for s in lines if not s.startswith("some ")])

    def test_saved_trial(self):
        import contextlib
        import io
        from pathlib import Path
        from settled import timing, verify_status

        raw = Path(__file__).with_name("raw") / "profile-dd-settled.log"
        trial = raw.read_text().split("GROUP F")[1].split("GROUP R")[0]
        lines = trial.splitlines()
        with contextlib.redirect_stdout(io.StringIO()):
            verify_status(lines, 50)
            timing(lines, 50)
            for prefix in ("pre0", "pre1", "afterWarm", "afterScore"):
                with self.subTest(prefix=prefix), self.assertRaises(ValueError):
                    verify_status([s for s in lines if not s.startswith("STATUS "+prefix)], 50)
            with self.assertRaises(ValueError):
                timing(lines, 49)
            with self.assertRaises(ValueError):
                verify_status(lines, 51)
