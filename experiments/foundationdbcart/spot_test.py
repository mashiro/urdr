import unittest

from spot import settled, summary


class SpotTest(unittest.TestCase):
    def test_placement(self):
        data = {
            "state": {"healthy": True},
            "moving_data": {"in_flight_bytes": 0, "in_queue_bytes": 0},
        }
        role = {"role": "storage", "stored_bytes": 12345678}
        self.assertFalse(settled(data, []))
        self.assertFalse(settled(data, [dict(role, stored_bytes=123)]))
        self.assertTrue(settled(data, [role]))
        data["moving_data"]["in_queue_bytes"] = 123
        self.assertFalse(settled(data, [role]))

    def test_audit(self):
        self.assertEqual(summary([{"events": 12}, {"events": 15}], "27|25|25|0|27"), 25)
        for row in ["27|25|25|1|27", "26|25|25|0|26", "27|25|25|0|26"]:
            with self.assertRaises(ValueError):
                summary([{"events": 27}], row)
