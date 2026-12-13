import contextlib
import copy
import io
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import plan


class Checks(unittest.TestCase):
    def setUp(self):
        self.ami = "ami-0123456789abcdef0"
        self.ssm = Mock()
        self.ssm.get_parameter.return_value = {"Parameter": {"Value": self.ami}}
        self.client = self.enterContext(patch("boto3.client", return_value=self.ssm))
        self.enterContext(patch("sky.clouds.aws.AWS.get_image_size", return_value=8))
        plan.ubuntu_image.cache_clear()
        self.addCleanup(plan.ubuntu_image.cache_clear)

    def test_ubuntu_image(self):
        self.assertEqual(plan.ubuntu_image("eu-west-3"), self.ami)
        self.client.assert_called_once_with("ssm", region_name="eu-west-3")
        self.ssm.get_parameter.assert_called_once_with(
            Name="/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
        )
        self.ssm.get_parameter.return_value = {"Parameter": {"Value": "invalid"}}
        with self.assertRaises(ValueError):
            plan.ubuntu_image("us-east-2")
        self.client.assert_called_with("ssm", region_name="us-east-2")

    def test_layout(self):
        for counts in [(1, 1, 1), (2, 4, 1), (4, 16, 16)]:
            cfg = copy.deepcopy(plan.CONFIG)
            for role, count in zip(("k6", "app", "db"), counts):
                cfg[role]["count"] = count
            cfg["otelop"]["enabled"] = True
            plan.validate(cfg)
            for role in plan.ROLES:
                task = plan.task_for(
                    cfg,
                    role,
                    "eu-west-3",
                    "eu-west-3c",
                    {"db": ["10.0.0.1"], "app": ["10.0.0.2"], "otelop": ["10.0.0.3"]},
                    "secret",
                )
                self.assertEqual(
                    task.envs["HOST_OTLP"],
                    "self" if role == "otelop" else "10.0.0.3:4317",
                )
                res = next(iter(task.resources))
                self.assertEqual(task.num_nodes, cfg[role]["count"])
                self.assertEqual(res.instance_type, cfg[role]["type"])
                self.assertEqual(res.zone, "eu-west-3c")
                self.assertTrue(res.use_spot)
                self.assertEqual(res.image_id, {"eu-west-3": self.ami})
                self.assertEqual(
                    res.to_yaml_config()["autostop"],
                    dict(idle_minutes=60, down=True, wait_for="none"),
                )
                self.assertEqual(bool(task.secrets), role in ("app", "db"))

        self.ssm.get_parameter.assert_called_once()

    def test_telemetry(self):
        cfg = copy.deepcopy(plan.CONFIG)
        ips = {"db": ["10.0.0.1"], "otelop": ["10.0.0.3"]}

        def app():
            return plan.task_for(
                cfg, "app", "eu-west-3", "eu-west-3c", ips, "dummy"
            ).envs

        cfg["otelop"]["enabled"] = True
        self.assertEqual(app()["OTEL_EXPORTER_OTLP_ENDPOINT"], "http://10.0.0.3:4317")
        self.assertEqual(
            app()["OTEL_TRACES_SAMPLER_ARG"], str(cfg["otelop"]["sample_ratio"])
        )
        cfg["otelop"]["enabled"] = False
        del ips["otelop"]
        self.assertNotIn("otelop", plan.roles(cfg))
        self.assertEqual(app()["OTEL_SDK_DISABLED"], "true")
        self.assertNotIn("OTEL_EXPORTER_OTLP_ENDPOINT", app())
        self.assertNotIn("HOST_OTLP", app())
        cfg["otelop"]["sample_ratio"] = 1.5
        with self.assertRaises(ValueError):
            plan.validate(cfg)

    def test_supervisor(self):
        import node

        with tempfile.TemporaryDirectory() as root, contextlib.chdir(root):
            output = Path(root) / "urdr-results"
            Path("run.sh").write_text("""
                trap 'test -e urdr-results/drained || exit 1; echo flushed > urdr-results/flush; exit 0' TERM
                sleep 0.2
                touch urdr-results/stop
                for i in {1..50}; do sleep 0.1; done
                exit 1
            """)
            Path("collector.sh").write_text("exit 0")
            Path("otelcol").write_text("""#!/usr/bin/env bash
                trap 'touch urdr-results/drained; exit 0' TERM
                echo "$OTEL_RESOURCE_ATTRIBUTES" > urdr-results/identity
                for i in {1..50}; do sleep 0.1; done
                exit 1
            """)
            Path("otelcol").chmod(0o700)
            with (
                patch.object(node, "wait_receiver"),
                patch.dict(
                    "os.environ",
                    HOST_OTLP="self",
                    SKYPILOT_NODE_RANK="0",
                    SKYPILOT_NODE_IPS="10.0.0.1",
                ),
            ):
                node.supervise("otelop", output)
            self.assertTrue((output / "done").exists())
            self.assertTrue((output / "flush").exists())
            self.assertTrue((output / "drained").exists())
            self.assertIn(
                "service.instance.id=otelop-0", (output / "identity").read_text()
            )
            self.assertFalse((output / "cpu.csv").exists())

    def test_host_samples(self):
        from check_results import HOST_METRICS, verify_hosts

        counts = {"app": 2, "k6": 1}
        rows = [
            (host, name, 100, 119, 20)
            for host in ("app-0", "app-1", "k6-0")
            for name in HOST_METRICS
        ]
        verify_hosts(rows, counts, 100, 120)
        for incomplete in (
            rows[1:],
            rows[:-1],
            [(*rows[0][:2], 100, 105, 6), *rows[1:]],
        ):
            with self.assertRaises(ValueError):
                verify_hosts(incomplete, counts, 100, 120)

    def test_capture(self):
        from capture import collect

        for failure in ("none", "wal", "timeout"):
            calls = []

            def runner(role):
                r = Mock()

                def stop(*args, **kwargs):
                    calls.append(role)
                    return int(failure == "timeout" and role == "otelop")

                def copy_files(*, source, target, up, **kwargs):
                    self.assertFalse(up)
                    self.assertEqual(source, "urdr-results/")
                    self.assertEqual(calls, ["app", "app", "db", "otelop"])
                    dest = Path(target)
                    if role == "k6":
                        (dest / "start.txt").write_text("100")
                    else:
                        self.assertEqual(role, "otelop")
                        (dest / "otelop.duckdb").write_bytes(b"database")
                        if failure == "wal":
                            (dest / "otelop.duckdb.wal").touch()

                r.run.side_effect = stop
                r.rsync.side_effect = copy_files
                return r

            handles = {role: Mock() for role in plan.ROLES}
            for role, handle in handles.items():
                handle.get_command_runners.return_value = [
                    runner(role) for _ in range(2 if role == "app" else 1)
                ]
            with (
                tempfile.TemporaryDirectory() as root,
                patch.dict("os.environ", LOAD_RESULTS=root),
            ):
                if failure == "none":
                    collect(handles)
                    self.assertTrue((Path(root) / "k6-0/start.txt").exists())
                else:
                    with self.assertRaisesRegex(RuntimeError, "Incomplete capture"):
                        collect(handles)
                    if failure == "timeout":
                        self.assertFalse(
                            (Path(root) / "otelop-0/otelop.duckdb").exists()
                        )

    @unittest.skipUnless(shutil.which("duckdb"), "optional DuckDB CLI")
    def test_snapshot(self):
        from check_results import check_snapshot

        with tempfile.TemporaryDirectory() as root:
            db = Path(root) / "otelop.duckdb"
            subprocess.run(
                [
                    "duckdb",
                    str(db),
                    "-c",
                    """
                CREATE TABLE resources AS SELECT 1 resource_hash,'urdr-load' service_name;
                CREATE TABLE spans AS SELECT 1 resource_hash;
                CREATE TABLE metric_series(service_name VARCHAR);
            """,
                ],
                check=True,
            )
            with self.assertRaises(ValueError):
                check_snapshot(db)
            subprocess.run(
                [
                    "duckdb",
                    str(db),
                    "-c",
                    "INSERT INTO metric_series VALUES ('urdr-load')",
                ],
                check=True,
            )
            self.assertEqual(check_snapshot(db), (1, 1))

    def test_payload(self):
        for role in plan.ROLES:
            task = plan.task_for(
                plan.CONFIG,
                role,
                "eu-west-3",
                "eu-west-3c",
                {"db": ["10.0.0.1"], "app": ["10.0.0.2"], "otelop": ["10.0.0.3"]},
                "dummy",
            )
            payload = plan.LocalSky.payload(task, "urdr-check-" + role)
            config = payload["override_skypilot_config"]
            self.assertEqual(config["aws"]["remote_identity"], "urdr-load-autodown")
            for cloud in ("gcp", "kubernetes", "ssh"):
                self.assertEqual(config[cloud]["remote_identity"], "NO_UPLOAD")
            self.assertTrue(payload["quiet_optimizer"])
            self.assertIn("idle_minutes: 60", payload["task"])
            self.assertIn("wait_for: none", payload["task"])
            self.assertIn("workdir:", payload["task"])
            self.assertIn(self.ami, payload["task"])

    def test_conflicting_identity(self):
        from sky import skypilot_config

        with patch.object(
            skypilot_config,
            "get_effective_workspace_region_config",
            return_value="LOCAL_CREDENTIALS",
        ), self.assertRaisesRegex(RuntimeError, "remote_identity"):
            plan.launch_config("eu-west-3")

    def test_instance_profile(self):
        import load_iam

        account = "123456789012"
        doc = load_iam.permissions(account)
        read, terminate = doc["Statement"]
        self.assertEqual(
            set(read["Action"]),
            {"ec2:DescribeInstances", "ec2:DescribeSecurityGroups", "ec2:DescribeVpcs"},
        )
        self.assertEqual(terminate["Action"], "ec2:TerminateInstances")
        self.assertEqual(terminate["Resource"], f"arn:aws:ec2:*:{account}:instance/*")
        conditions = terminate["Condition"]
        self.assertEqual(conditions["StringEquals"]["ec2:InstanceMarketType"], "spot")
        self.assertIn("ec2:ResourceTag/ray-cluster-name", conditions["StringLike"])
        self.assertEqual(
            conditions["ArnEquals"]["ec2:InstanceProfile"],
            f"arn:aws:iam::{account}:instance-profile/urdr-load-autodown",
        )
        iam = Mock()
        profile = {
            "Arn": conditions["ArnEquals"]["ec2:InstanceProfile"],
            "Roles": [
                {"RoleName": load_iam.NAME, "AssumeRolePolicyDocument": load_iam.TRUST}
            ],
        }
        iam.get_instance_profile.return_value = {"InstanceProfile": profile}
        iam.list_attached_role_policies.return_value = {"AttachedPolicies": []}
        iam.list_role_policies.return_value = {"PolicyNames": [load_iam.NAME]}
        iam.get_role_policy.return_value = {"PolicyDocument": doc}
        load_iam.verify(iam, account)
        for response, key, value in [
            (
                iam.list_attached_role_policies.return_value,
                "AttachedPolicies",
                ["AmazonS3FullAccess"],
            ),
            (
                iam.list_role_policies.return_value,
                "PolicyNames",
                [load_iam.NAME, "extra"],
            ),
            (iam.get_role_policy.return_value, "PolicyDocument", {}),
            (iam.list_role_policies.return_value, "IsTruncated", True),
            (profile, "Roles", [{"RoleName": "skypilot-v1"}]),
            (profile, "Roles", []),
        ]:
            with patch.dict(response, {key: value}), self.assertRaises(RuntimeError):
                load_iam.verify(iam, account)

    def test_results(self):
        from check_results import check

        line = "URDR_RESULT generator=0 checks: 5 passed, 0 failed"
        self.assertEqual(check(line + "\n" + line.replace("=0", "=1"), 2), 10)
        for bad in [
            line,
            line + line,
            line + line.replace("=0", "=1").replace("0 failed", "1 failed"),
        ]:
            with self.assertRaises(ValueError):
                check(bad, 2)

    def test_estimate(self):
        from estimate import disk_and_ip, minutes

        rates = {
            "EBS:VolumeUsage.gp3": 0.0928,
            "EBS:VolumeP-IOPS.gp3": 0.0058,
            "EBS:VolumeP-Throughput.gp3": 47.5136,
            "PublicIPv4:InUseAddress": 0.005,
        }
        self.assertAlmostEqual(
            disk_and_ip(50, 3500, 218, rates), 0.005 + (4.64 + 2.9 + 4.3152) / 730
        )
        self.assertAlmostEqual(disk_and_ip(50, 3000, 125, rates), 0.005 + 4.64 / 730)
        self.assertEqual(minutes({"VUS": "1,8,32", "DURATION": "20s"}), 2)
        self.assertEqual(minutes({"VUS": "1,2", "DURATION": "3m"}), 7)

    def test_estimate_before_launch(self):
        with (
            patch.object(
                plan, "prices", return_value={("eu-west-3", "eu-west-3b"): 0.0288}
            ),
            patch("estimate.regional_rates", return_value={}),
            patch("sys.argv", ["plan.py", "--launch"]),
            patch.dict("os.environ", LOAD_BUNDLE=".", LOAD_RESULTS="."),
            patch("signal.signal"),
            patch("load_iam.preflight") as preflight,
            patch.object(plan, "run") as launch,
            contextlib.redirect_stdout(io.StringIO()) as output,
        ):
            launch.side_effect = lambda *_: self.assertIn(
                "Estimated run:", output.getvalue()
            )
            plan.main()
            launch.assert_called_once()
            preflight.assert_called_once()
            preflight.side_effect = RuntimeError("unsafe profile")
            with self.assertRaisesRegex(RuntimeError, "unsafe profile"):
                plan.main()
            launch.assert_called_once()
            self.assertIn("Spot compute only", output.getvalue())

    def test_zone(self):
        prices = {
            "app": {"a": 2, "b": 1, "c": 0},
            "db": {"a": 1, "b": 3},
            "k6": {"a": 1, "b": 1},
        }
        self.assertEqual(plan.cheapest(prices, dict(app=4, db=1, k6=1)), (8, "b"))
        self.assertEqual(plan.cheapest(prices, dict(app=1, db=1, k6=1)), (4, "a"))

    def test_cleanup(self):
        cfg = copy.deepcopy(plan.CONFIG)
        cfg["otelop"]["enabled"] = True
        for fail in (None, "otelop", "db", "app", "k6", "logs", "collect", "down"):
            fake = Mock()

            def launch(task, cluster_name):
                if cluster_name.endswith(str(fail)):
                    raise RuntimeError("launch failed")
                return (
                    1,
                    Mock(
                        cached_internal_ips=[
                            f"10.0.0.{i + 1}" for i in range(task.num_nodes)
                        ]
                    ),
                )

            fake.launch.side_effect = launch
            fake.get.side_effect = lambda v: v
            fake.tail_logs.return_value = int(fail == "logs")
            if fail == "collect":
                fake.collect.side_effect = RuntimeError("collection failed")
            if fail == "down":
                fake.down.side_effect = [
                    RuntimeError("first cleanup failed"),
                    None,
                    None,
                    None,
                ]
            try:
                with (
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    plan.run(cfg, "eu-west-3", "eu-west-3c", fake)
                self.assertIsNone(fail)
            except RuntimeError as e:
                if fail == "down":
                    self.assertIn("Verify cleanup", str(e))
                elif fail == "collect":
                    self.assertEqual(str(e), "collection failed")
                elif fail == "logs":
                    self.assertEqual(str(e), "k6 job failed")
                else:
                    self.assertEqual(str(e), "launch failed")
            if fail in (None, "logs", "down", "collect"):
                fake.collect.assert_called_once()
                calls = [c[0] for c in fake.method_calls]
                self.assertLess(calls.index("collect"), calls.index("down"))
            self.assertEqual(
                {c.args[0] for c in fake.down.call_args_list},
                {c.kwargs["cluster_name"] for c in fake.launch.call_args_list},
            )

    def test_unsafe_settings(self):
        for key, value in [("use_spot", False), ("autostop", False)]:
            cfg = copy.deepcopy(plan.CONFIG)
            cfg["resources"][key] = value
            with self.assertRaises(ValueError):
                plan.validate(cfg)

    def test_adapted_scenario(self):
        # Evaluate initialization and summaries only. No HTTP client is loaded.
        source = Path("../cart.js").read_text()
        source = (
            "\n".join(
                line for line in source.splitlines() if not line.startswith("import ")
            )
            .replace("export default function ()", "function unused()")
            .replace("export ", "")
        )
        js = (
            """const __ENV={APP_IPS:"10.0.0.1 10.0.0.2",GENERATOR:"1",VUS:"1"};
        """
            + source
            + """
        const metrics={checks:{values:{passes:4,fails:0}}};
        if(!handleSummary({metrics}).stdout.includes("Incomplete summary"))throw Error("incomplete");
        for (const op of ops) {
            metrics["http_req_duration{scenario:vus_1,op:"+op+"}"]={values:{count:1,med:1,"p(95)":2,"p(99)":3}};
            metrics["checks{scenario:vus_1,check:"+op+"}"]={values:{fails:0}};
        }
        console.log(handleSummary({metrics}).stdout);
        """
        )
        out = subprocess.check_output(["node"], input=js, text=True)
        self.assertIn("URDR_RESULT generator=1 checks: 4 passed, 0 failed", out)

    def test_files(self):
        for f in [Path("collector.sh"), *Path(".").glob("*/*.sh")]:
            subprocess.run(["shellcheck", str(f)], check=True)
        subprocess.run(
            ["node", "--input-type=module", "--check"],
            input=Path("../cart.js").read_bytes(),
            check=True,
        )


if __name__ == "__main__":
    unittest.main()
