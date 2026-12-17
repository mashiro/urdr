import unittest
from pathlib import Path

from adaptive_pull import parse, gates, settling


class AdaptiveTest(unittest.TestCase):
    def test_switch_boundaries(self):
        self.assertEqual(settling("X", [8_010_000, 17_000_000, 24_000_000]),
                         [0, 10_000, 1_000_000])
        self.assertEqual(settling("Y", [100, 8_000_000, 16_000_000]), [100, 0, 0])
        self.assertEqual(settling("X", []), [0, None, 0])
        self.assertEqual(settling("X", [8_010_000, 9_100_000, 10_000_000]),
                         [0, 2_000_000, None])

    def test_gates(self):
        s = dict(Gets=200, LagUS=[100, 200], Scans=100, Fallbacks=0)
        f = dict(ID="a51200HF1", Rate=512, OK=100, Errors=0, ScheduledUS=[100, 200],
                 Names={"f": s})
        a = dict(f, ID="a51202HA1", Names={"a": dict(s, Fallbacks=1)})
        self.assertEqual(gates(f, a), ["fallback0"])
        f["ID"], a["ID"] = "a51200UF1", "a51202UA1"
        self.assertEqual(gates(f, a), ["gets0", "lag0"])
        a["Names"]["a"].update(Gets=100, LagUS=[85, 200])
        self.assertEqual(gates(f, a), [])
        f["ID"], a["ID"] = "a51200XF1", "a51202XA1"
        a["Names"]["a"]["SwitchUS"] = [9_000_001, 16_000_001]
        self.assertEqual(gates(f, a), ["switch0"])

    def test_campaign(self):
        lines = Path("raw/profile-adaptive.log").read_text().splitlines()
        self.assertEqual(len(parse(lines)), 66)
        for prefix in ("REPLAY ", "AUDIT ", "ARM ", "PASS"):
            with self.assertRaises(ValueError):
                parse([line for line in lines if not line.startswith(prefix)])
        for field in ("Full", "Hits", "Fallbacks", "Gets", "Acked", "ColdHalf"):
            with self.assertRaises(ValueError):
                parse([line.replace(f'"{field}":', f'"{field}":-1,"old":')
                       for line in lines])
