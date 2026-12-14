"""Exercise the process boundary without importing or contacting SkyPilot."""

import ast
import json
import time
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
assert config["gcp"]["remote_identity"] == "NO_UPLOAD"
with (root / "calls").open("a") as f:
    print(*args, file=f)
if cmd == "api":
    server = dict(version="0.14.3", status="healthy", url=os.environ["SKYPILOT_API_SERVER_ENDPOINT"])
    if fail == "remote":
        server["url"] = "https://example.org"
    print(json.dumps(dict(client=dict(version="0.14.3"), server=server, user="tester")))
elif cmd == "workspace":
    print(json.dumps(dict(workspace="other" if fail == "workspace" else "lab")))
elif cmd == "launch":
    task = yaml.safe_load(pathlib.Path(args[-1]).read_text())
    res = task["resources"]
    assert res["use_spot"] is True
    assert res["autostop"] == dict(idle_minutes=60, down=True, wait_for="none")
    if "--dryrun" in args:
        if res["instance_type"] == "m7i.xlarge":
            assert res["infra"] == "aws/us-west-2/us-west-2a"
        assert "workdir" not in task and "PGPASSWORD" not in os.environ
        zone = "us-west-2a"
        market = "" if fail == "demand" else "[Spot]"
        print("Considered resources (1 node):")
        print(f"AWS ({zone})  {res['instance_type']}{market}  4  8  -  0.04  ✔")
    else:
        name = args[args.index("-c")+1]
        role = name.split("-")[-1]
        assert res["infra"] == "aws/us-west-2/us-west-2a"
        assert res["image_id"] == "ami-0123456789abcdef0"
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
elif cmd == "logs":
    assert args[-1] == "7"
    if "--tail" in args:
        assert args[args.index("--tail") + 1] == "0"
    role = args[-2].split("-")[-1]
    if "--status" in args:
        sys.exit(int(fail == "status" and role == "k6"))
    if role == "k6":
        if fail != "start":
            print("URDR_START 0 100.123")
        if fail == "multi":
            print("URDR_START 1 100.456")
            print("URDR_RESULT generator=1 checks: 5 passed, 0 failed")
        if fail != "logs":
            print("URDR_RESULT generator=0 checks: 5 passed, 0 failed")
    else:
        print("URDR_IPS", {"otelop":"10.0.0.1", "db":"10.0.0.2", "app":"10.0.0.3"}[role])
elif cmd == "exec":
    if "snapshot" in args[-1]:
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
                               region="us-west-2", autostop=60, to_down=fail != "timer", workspace="lab",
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
        approval = root / "approval.json"
        if fail != "guard":
            import load_iam
            import yaml

            account = "123456789012"
            profile = load_iam.expected_profile(account)
            if fail == "policy":
                profile["managed"] = ["AdministratorAccess"]
            identities = yaml.safe_load(Path("identity.yaml").read_text())
            if fail == "upload":
                identities["gcp"]["remote_identity"] = "LOCAL_CREDENTIALS"
            approval.write_text(json.dumps(dict(
                reviewed_at=int(time.time()) - (3601 if fail == "expired" else 0),
                user="tester", workspace="lab", account=account,
                region="us-west-2", image="ami-0123456789abcdef0",
                profile=profile, identities=identities,
            )))
        env = dict(HOME=tmp, PATH=tmp, TMPDIR=tmp,
                   LOAD_RESULTS=tmp, LOAD_BUNDLE=tmp, FAIL=fail)
        args = [sys.executable, "-B", "-c", (
            "import plan; from pathlib import Path; "
            f"plan.APPROVAL = Path({str(approval)!r}); "
            "[plan.CONFIG[r].update(count=1, type='c7i.xlarge') for r in plan.ROLES]; "
            f"plan.CONFIG['otelop']['enabled'] = {fail != 'off'}; "
            f"plan.CONFIG['k6']['count'] = {2 if fail == 'multi' else 1}; "
            "plan.CONFIG['db']['type'] = 'm7i.xlarge'; plan.main()"
        )]
        if fail != "plan":
            args.append("--launch")
        proc = subprocess.run(args,
                              env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(proc.returncode == 0, fail in ("", "plan", "off", "multi"), proc.stdout + proc.stderr)
        if fail in ("guard", "expired", "upload", "policy"):
            self.assertFalse((root / "calls").exists())
            return
        calls = (root / "calls").read_text().splitlines()
        started = [c.split()[c.split().index("-c")+1] for c in calls
                   if c.startswith("launch ") and "--dryrun" not in c]
        ended = [c.split()[-1] for c in calls if c.startswith("down ")]
        self.assertEqual(ended, started[::-1])
        if fail == "plan":
            self.assertIn("Estimated run:", proc.stdout)
            self.assertTrue(any("--dryrun" in c for c in calls))
            self.assertFalse(started)
            return
        if fail in ("remote", "demand", "workspace"):
            self.assertFalse(started)
            return
        if fail == "off":
            self.assertEqual([n.split("-")[-1] for n in started], ["db", "app", "k6"])
            self.assertFalse(any("snapshot" in c for c in calls))
            return
        if fail == "multi":
            self.assertEqual((root / "k6-1/start.txt").read_text().strip(), "100.456")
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
            self.assertEqual((root / "k6-0/start.txt").read_text().strip(), "100.123")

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
            "", "plan", "multi", "off", "start", "fallback", "timer", "linger", "remote", "guard", "demand",
            "policy", "expired", "upload", "workspace", "app", "logs", "status",
            "drain", "wal", "short", "duplicate", "damage", "down",
        ):
            with self.subTest(fail=fail):
                self.exercise(fail)
