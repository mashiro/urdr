import unittest

import error_paths as e


class Paths(unittest.TestCase):
    def test_public_response(self):
        raw = '{"code":"aborted","message":"cart version conflict"}\n409'
        e.check_public(raw, "stale")
        for bad in (raw.replace("409", "500"), raw.replace("conflict", "private"),
                    raw.replace("}", ',"details":[{}]}'), raw.replace("aborted", "internal")):
            with self.assertRaises(AssertionError):
                e.check_public(bad, "stale")

    def test_filter(self):
        self.assertEqual(e.decode('{"code":"internal","message":"secret"}\n500', 0),
                         (500, "internal", {}))
        for raw in ('{"code":"secret"}', 'private', '[]',
                    '{"version":"2","token":"secret"}'):
            self.assertNotIn("secret", str(e.decode(raw+"\n200", 0)))
        self.assertEqual(e.decode('private\n000', 28), (0, "timeout", {}))

    def test_distinct(self):
        self.assertEqual(e.reason(["aborted"]*5), "conflict-limit")
        self.assertEqual(e.reason(["unavailable"]*5), "unavailable-limit")
        self.assertEqual(e.reason(["aborted"]*4), "unresolved")
        self.assertEqual(e.reason(["aborted"]*4+["unavailable"]), "mixed-limit")

    def test_success(self):
        token = "s1.MDAwMDAwMDAwNTIwYzY3YjAwMDA.Mjc6Mg"
        raw = '{"version":"2","token":"' + token + '","message":"secret"}\n200'
        self.assertEqual(e.decode(raw, 0), (200, "ok", {"version": "2", "token": token}))
        self.assertEqual(e.decode('{"code":"private","message":"secret"}\n500', 0),
                         (500, "unclassified", {}))


def ledger(name):
    import json
    from pathlib import Path

    path = Path(__file__).parent / "raw" / "error-paths" / (name + ".log")
    lines = path.read_text().splitlines()
    rows = [json.loads(line[8:]) for line in lines if line.startswith("request ")]
    audits = [int(line.split("=")[1]) for line in lines if line.startswith("durable OK events=")]
    assert any(line.startswith("verified ") for line in lines)
    return rows, audits


class Evidence(unittest.TestCase):
    def test_controls(self):
        for name in ("control", "original", "public"):
            with self.subTest(name=name):
                self.check_control(name)

    def check_control(self, name):
        rows, audits = ledger(name)
        self.assertEqual(audits, [7, 10, 10])
        initial = {r["key"]: r for r in rows if r["phase"] == "control"}
        replay = {r["key"]: r for r in rows if r["phase"] == "replay"}
        self.assertEqual(initial.keys(), replay.keys())
        expected = {"stale": (409, "aborted"), "offline": (503, "unavailable")}
        for key in ("stale", "offline", "lost"):
            verdict = expected.get(key) if name == "public" else None
            self.assertEqual((initial[key]["http"], initial[key]["code"]), verdict or (500, "internal"))
        self.assertEqual(initial["stale"]["events"].count(["commit", "aborted"]), 5)
        self.assertEqual(initial["offline"]["events"].count(["lookup", "unavailable"]), 5)
        changed, = [row for row in rows if row["phase"] == "changed"]
        self.assertEqual((changed["http"], changed["code"], changed["commits"]), (400, "invalid_argument", 0))
        self.assertEqual(initial["stale"]["conflicts"], 5)
        self.assertEqual(initial["offline"]["commits"], 0)
        self.assertEqual(initial["late"]["http"], 504)
        self.assertIn(["stored", "ok", replay["lost"]["token"]], initial["lost"]["events"])
        for key, row in replay.items():
            self.assertEqual(row["commits"], int(key in ("stale", "offline", "late")))
            self.assertEqual((row["app"], row["http"]), (1, 200))
        self.assertEqual({r["key"] for r in rows if r["phase"] == "confirm"}, {"stale", "offline", "late"})
        for row in rows:
            if row["phase"] == "confirm":
                self.assertEqual(row["token"], replay[row["key"]]["token"])
                self.assertEqual(row["version"], replay[row["key"]]["version"])
                self.assertEqual(row["commits"], 0)

    def test_fault(self):
        rows, audits = ledger("fault")
        first = {r["key"]: r for r in rows if r["phase"] == "fault"}
        replay = {r["key"]: r for r in rows if r["phase"] == "replay"}
        self.assertEqual(len(first), 100)
        self.assertEqual(first.keys(), replay.keys())
        self.assertEqual(audits, [36963, 36964, 36964])
        failed = first["live-16"]
        self.assertEqual((failed["http"], failed["code"]), (500, "internal"))
        self.assertEqual(failed["events"].count(["commit", "aborted"]), 5)
        self.assertEqual(failed["events"].count(["conflict", "ok"]), 5)
        self.assertEqual(failed["events"][-1], ["app", "aborted"])
        self.assertEqual(failed["limit"], "conflict-limit")
        for key, row in replay.items():
            self.assertEqual(row["commits"], int(key == "live-16"))
            self.assertEqual(row["http"], 200)
            if key != "live-16":
                self.assertEqual(row["token"], first[key]["token"])
        confirm, = [r for r in rows if r["phase"] == "confirm"]
        self.assertEqual(confirm["token"], replay["live-16"]["token"])
        self.assertEqual(confirm["commits"], 0)
