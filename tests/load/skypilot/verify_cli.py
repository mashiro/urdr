"""Exercise the process boundary without importing or contacting SkyPilot."""

import ast
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

FAKE = r'''
import json, os, pathlib, subprocess, sys, yaml
args = sys.argv[1:]
cmd = args[0]
root = pathlib.Path(os.environ["LOAD_RESULTS"])
fail = os.environ.get("FAIL")
assert os.environ["SKYPILOT_API_SERVER_ENDPOINT"] == "http://127.0.0.1:46580"
config = yaml.safe_load(pathlib.Path(os.environ["SKYPILOT_PROJECT_CONFIG"]).read_text())
assert config["aws"]["remote_identity"] == "urdr-load-autodown"
assert all(v["remote_identity"] == "NO_UPLOAD" for k,v in config.items() if k != "aws")
region = "ap-southeast-2" if fail == "multi" else "us-west-2"
zone = region + ("b" if fail == "multi" else "a")
placement = f"aws/{region}/{zone}"
with (root / "calls").open("a") as f:
    print(*args, file=f)
if cmd == "api":
    server = dict(version="0.14.3", status="healthy", url=os.environ["SKYPILOT_API_SERVER_ENDPOINT"])
    if fail == "remote":
        server["url"] = "https://example.org"
    print(json.dumps(dict(client=dict(version="0.14.3"), server=server, user="tester")))
elif cmd == "workspace":
    print(json.dumps(dict(workspace=None if fail == "workspace" else "lab")))
elif cmd == "launch":
    task = yaml.safe_load(pathlib.Path(args[-1]).read_text())
    res = task["resources"]
    assert res["use_spot"] is True
    assert res["autostop"] == dict(idle_minutes=60, down=True, wait_for="none")
    if "--dryrun" in args:
        assert res["infra"] == (placement if res["instance_type"] == "m7i.xlarge" else "aws")
        if fail == "mixed-zone" and res["instance_type"] == "m7i.xlarge":
            zone = "us-west-2c"
        assert "workdir" not in task and "PGPASSWORD" not in os.environ
        market = "" if fail == "demand" else "[Spot]"
        print("Considered resources (1 node):")
        print(f"AWS ({zone})  {res['instance_type']}{market}  4  8  -  0.04  ✔")
    else:
        name = args[args.index("-c")+1]
        role = name.split("-")[-1]
        assert res["infra"] == placement and "image_id" not in res
        assert "--workspace" in args and args[args.index("--workspace")+1] == "lab"
        if role == "k6":
            assert task["envs"].get("HOST_OTLP") == (None if fail == "off" else "10.0.0.1:4317")
        assert (role in ("app","db")) == ("--secret" in args and "PGPASSWORD" in os.environ)
        if role in ("app","db"):
            password = os.environ["PGPASSWORD"]
            assert password not in str(task) + str(args)
            print(password, file=sys.stderr)
            (root / "secret").write_text(password)
        if role == fail:
            sys.exit(1)
        (root / name).write_text(json.dumps(task))
        print("Job ID: 7")
elif cmd == "queue":
    assert "-o" in args and "json" in args
    name = args[-1]
    status = "FAILED" if fail in ("status", "partial", "threshold") and name.endswith("-k6") else "SUCCEEDED"
    print("Fetching job queue for:", name)
    print(json.dumps({name: [dict(job_id=8, status="FAILED"), dict(job_id=7, status=status)]}, indent=2))
elif cmd == "exec":
    role = args[1].split("-")[-1]
    if "ips.txt" in args[-1]:
        print("URDR_IPS", {"otelop":"10.0.0.1", "db":"10.0.0.2", "app":"10.0.0.3"}[role])
    elif "summary.json" in args[-1]:
        assert role == "k6"
        if fail in ("status", "partial", "threshold"):
            assert "-f failed" in args[-1]
        count = 2 if fail in ("multi", "partial") else 1
        assert int(args[args.index("--num-nodes")+1]) == count
        if fail != "missing":
            for rank in range(count):
                if fail == "partial" and rank == 1:
                    continue
                data = dict(generator=rank, start=["100.123","100.456"][rank], complete=True,
                            passed=5, failed=int(fail in ("threshold","checks")), summary="k6 table")
                if fail == "start":
                    del data["start"]
                print("(pid=10) URDR_K6", json.dumps(data))
                if fail == "duplicate-result":
                    print("URDR_K6", json.dumps(data))
    elif "snapshot" in args[-1]:
        directory = root / "urdr-results"
        directory.mkdir()
        (directory / "done").touch()
        (directory / "otelop.duckdb").write_bytes(bytes(range(256))*100)
        if fail == "wal":
            (directory / "otelop.duckdb.wal").touch()
        data = subprocess.check_output([sys.executable, "capture.py", "snapshot"], env=dict(os.environ, HOME=str(root)))
        lines = data.splitlines()
        if fail == "short":
            lines.pop()
        if fail == "duplicate":
            lines.insert(1,lines[0])
        if fail == "damage":
            lines[0] = lines[0][:-4] + b"AAAA"
        for line in lines:
            print("(task, pid=123) " + line.decode())
    elif fail == "drain" and any(a.endswith("-otelop") for a in args):
        sys.exit(1)
elif cmd == "down":
    if fail != "down" or not args[-1].endswith("-k6"):
        if fail != "linger" or not args[-1].endswith("-k6"):
            (root / args[-1]).unlink(missing_ok=True)
        print("Terminating cluster " + args[-1] + "...done.")
elif cmd == "status":
    name = args[-1]
    if (root / name).exists():
        market = "" if fail == "fallback" and name.endswith("-db") else "[spot]"
        task = json.loads((root / name).read_text())
        count = task["num_nodes"]
        kind = task["resources"]["instance_type"]
        print(json.dumps([dict(name=name, nodes=count, status="UP", cloud="AWS",
                               region=region, autostop=60, to_down=fail != "timer", workspace="lab",
                               resources_str_full=f"{count}x{market}({kind}, disk=50)")]))
    else:
        print("[]")
else:
    sys.exit(42)
'''


class CLI(unittest.TestCase):
    def exercise(self, fail=""):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(tmp)
        sky = root / "sky"
        sky.write_text(f"#!{sys.executable}\n" + FAKE)
        sky.chmod(0o700)
        env = dict(HOME=tmp, PATH=tmp, TMPDIR=tmp,
                   LOAD_RESULTS=tmp, LOAD_BUNDLE=tmp, FAIL=fail)
        if fail == "override":
            env["SKYPILOT_CONFIG"] = "unexpected"
        args = [sys.executable, "-B", "-c", (
            "import plan; "
            "[plan.CONFIG[r].update(count=1, type='c7i.xlarge') for r in plan.ROLES]; "
            f"plan.CONFIG['otelop']['enabled'] = {fail != 'off'}; "
            f"plan.CONFIG['k6']['count'] = {2 if fail in ('multi', 'partial') else 1}; "
            "plan.CONFIG['db']['type'] = 'm7i.xlarge'; plan.main()"
        )]
        if fail != "plan":
            args.append("--launch")
        proc = subprocess.run(args,
                              env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(proc.returncode == 0, fail in ("", "plan", "off", "multi"), proc.stdout + proc.stderr)
        if fail == "override":
            self.assertFalse((root / "calls").exists())
            return
        calls = (root / "calls").read_text().splitlines()
        self.assertFalse(any(c.startswith("logs ") for c in calls))
        started = [c.split()[c.split().index("-c")+1] for c in calls
                   if c.startswith("launch ") and "--dryrun" not in c]
        ended = [c.split()[-1] for c in calls if c.startswith("down ")]
        self.assertEqual(ended, started[::-1])
        if fail == "plan":
            self.assertIn("Estimated run:", proc.stdout)
            self.assertTrue(any("--dryrun" in c for c in calls))
            self.assertFalse(started)
            return
        if fail in ("remote", "demand", "workspace", "mixed-zone"):
            self.assertFalse(started)
            return
        record = json.loads((root / "run.json").read_text())
        self.assertEqual(record["clusters"][:len(started)], started)
        self.assertGreater(record["estimate"]["low_usd"], 0)
        self.assertFalse((root / "run.log").exists())
        if fail == "off":
            self.assertEqual([n.split("-")[-1] for n in started], ["db", "app", "k6"])
            self.assertFalse(any("snapshot" in c for c in calls))
            return
        if fail == "multi":
            self.assertTrue((root / "k6-1/summary.json").is_file())
        if fail in ("threshold", "status", "partial", "checks"):
            summary = root / "k6-0/summary.json"
            self.assertTrue(summary.is_file(), proc.stderr)
            self.assertEqual(json.loads(summary.read_text())["failed"], int(fail in ("threshold", "checks")))
            self.assertFalse((root / "k6-1/summary.json").exists())
            self.assertIn("Unsuccessful checks" if fail == "checks" else "FAILED", proc.stderr)
        self.assertEqual(len(started), {"app": 3, "fallback": 2, "timer": 1}.get(fail, 4))
        if fail == "timer":
            return
        secret = (root / "secret").read_text()
        self.assertNotIn(secret, proc.stdout + proc.stderr + str(calls))
        db = root / "otelop-0/otelop.duckdb"
        if fail in ("wal", "short", "duplicate", "damage", "drain"):
            self.assertFalse(db.exists())
        elif fail != "app":
            self.assertEqual(db.read_bytes(), bytes(range(256))*100)
        if not fail:
            drained = [c.split()[1] for c in calls if c.startswith("exec ") and "touch stop" in c]
            self.assertEqual(drained, started[:3][::-1])
            self.assertNotIn("URDR_SNAPSHOT", proc.stdout + proc.stderr)
            self.assertIn("Estimated run:", proc.stdout)
            self.assertTrue((root / "k6-0/summary.json").is_file())

    def test_lifecycle(self):
        for path in Path(".").glob("*.py"):
            for node in ast.walk(ast.parse(path.read_text())):
                modules = []
                if isinstance(node, ast.Import):
                    modules = [item.name for item in node.names]
                if isinstance(node, ast.ImportFrom):
                    modules = [node.module]
                for module in modules:
                    self.assertNotIn(module.split(".")[0], {"sky", "boto3", "botocore"})
        for fail in (
            "", "plan", "multi", "off", "start", "fallback", "timer", "linger", "remote", "override", "demand",
            "mixed-zone", "workspace", "app", "missing", "duplicate-result", "status",
            "threshold", "partial", "checks",
            "drain", "wal", "short", "duplicate", "damage", "down",
        ):
            with self.subTest(fail=fail):
                self.exercise(fail)
