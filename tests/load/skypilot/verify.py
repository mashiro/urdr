import contextlib
import copy
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import plan
from verify_cli import CLI


class Checks(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict("os.environ", LOAD_BUNDLE="."))

    def test_identity_boundary(self):
        identity = Path(".sky.yaml").read_text()
        for invalid in (
            identity.replace("urdr-load-autodown", "SERVICE_ACCOUNT"),
            identity.replace("urdr-load-autodown", "NO_UPLOAD"),
            identity.replace("NO_UPLOAD", "LOCAL_CREDENTIALS"),
        ):
            with patch.object(Path, "read_text", return_value=invalid):
                with self.assertRaises(RuntimeError):
                    plan.check_identities()

    def test_job_status(self):
        running = '{"cluster":[{"job_id":7,"status":"RUNNING"}]}'
        succeeded = running.replace("RUNNING", "SUCCEEDED")
        with patch.object(plan, "sky", side_effect=[running, succeeded]) as sky:
            with patch("plan.time.sleep"):
                plan.wait_for_job("cluster", "7", 60)
            self.assertEqual(sky.call_count, 2)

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
                    "aws/eu-west-3/eu-west-3c",
                    {"db": ["10.0.0.1"], "app": ["10.0.0.2"], "otelop": ["10.0.0.3"]},
                )
                self.assertEqual(
                    task["envs"]["HOST_OTLP"],
                    "self" if role == "otelop" else "10.0.0.3:4317",
                )
                self.assertIn("bash collector.sh", task["setup"])
                self.assertNotIn("node.py", task["setup"])
                self.assertIn("python3 node.py", task["run"])
                self.assertNotIn("install", task["run"])
                if role != "app":
                    self.assertIn("mise install", task["setup"])
                    self.assertEqual(task["run"], '"$HOME/.local/bin/mise" exec -- python3 node.py')
                if role == "otelop":
                    self.assertIn("otelop --version", task["setup"])
                res = task["resources"]
                self.assertEqual(task["num_nodes"], cfg[role]["count"])
                self.assertEqual(res["instance_type"], cfg[role]["type"])
                self.assertEqual(res["infra"], "aws/eu-west-3/eu-west-3c")
                self.assertTrue(res["use_spot"])
                self.assertNotIn("image_id", res)
                self.assertEqual(
                    res["autostop"],
                    dict(idle_minutes=60, down=True, wait_for="none"),
                )
                self.assertNotIn("secrets", task)

    def test_telemetry(self):
        cfg = copy.deepcopy(plan.CONFIG)
        ips = {"db": ["10.0.0.1"], "otelop": ["10.0.0.3"]}

        def app():
            return plan.task_for(
                cfg, "app", "aws/eu-west-3/eu-west-3c", ips
            )["envs"]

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
            Path("otelcol").write_text("""#!/usr/bin/env bash
                if [[ $1 == validate ]]; then exit 0; fi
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

    def test_k6_output(self):
        # No network barrier, real k6 or application in this test.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "urdr-results").mkdir()
            (root / "ready.py").touch()
            fake = root / "k6"
            fake.write_text("""#!/bin/bash
echo "$*"
echo "${K6_OTEL_GRPC_EXPORTER_ENDPOINT:-} ${K6_OTEL_GRPC_EXPORTER_INSECURE:-} ${K6_OTEL_SERVICE_NAME:-}"
""")
            fake.chmod(0o700)
            env = dict(
                HOME=tmp, PATH=f"{tmp}:/bin:/usr/bin", SKYPILOT_NODE_RANK="2",
                APP_IPS="10.0.0.3", MODE="cart", VUS="1", DURATION="1s", COMMAND_IDS="0",
            )
            for endpoint in ("10.0.0.1:4317", ""):
                output = subprocess.check_output(
                    ["bash", str(Path("k6/run.sh").resolve())],
                    cwd=tmp, env=dict(env, HOST_OTLP=endpoint), text=True,
                )
                if endpoint:
                    self.assertIn("--out opentelemetry", output)
                    self.assertIn("--tag generator=2", output)
                    self.assertIn("10.0.0.1:4317 true urdr-k6", output)
                else:
                    self.assertNotIn("--out", output)

    def test_k6_points(self):
        from check_results import check_generators

        config = {"workload": {"DURATION": "10s", "VUS": "1,8"}}
        results = [dict(generator=i, start=str(100 + i)) for i in range(2)]
        rows = [
            f"{rank},vus_{vus},{metric},{start + rank + second}"
            for rank in range(2)
            for vus, start in [(1, 100), (8, 115)]
            for metric in ("http_req_duration", "checks.total")
            for second in range(1, 11)
        ]
        with patch("check_results.subprocess.check_output") as query:
            def verify(points):
                query.return_value = "\n".join(points)
                check_generators(Path("test.duckdb"), config, results)

            verify(rows)
            verify(rows[1:])  # Allow jitter in the first export.
            verify([*rows[:9], "0,vus_1,http_req_duration,112.5", *rows[10:]])
            for partial in (rows[10:], rows[:-8], rows[:23] + rows[29:], rows[:43] + rows[49:]):
                with self.assertRaisesRegex(ValueError, "k6"):
                    verify(partial)

    def test_partial_capture(self):
        import sys

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "load.yaml").write_text("k6: {count: 2}\notelop: {enabled: true}\n")
            (root / "k6-0").mkdir()
            (root / "k6-0/summary.json").write_text("{}")
            args = [sys.executable, "-B", "check_results.py", tmp]
            partial = subprocess.run([*args, "--partial"], capture_output=True, text=True)
            self.assertEqual(partial.returncode, 0, partial.stderr)
            self.assertNotIn("checks passed", partial.stdout)
            strict = subprocess.run(args, capture_output=True, text=True)
            self.assertNotEqual(strict.returncode, 0)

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

    def test_results(self):
        from check_results import check

        one = dict(generator=0, start="100.123", passed=5, failed=0, summary="table", complete=True)
        two = dict(one, generator=1)
        self.assertEqual(check([one, two], 2), 10)
        for bad in (
            [one], [one, one], [one, dict(two, failed=1)],
            [one, dict(two, complete=False)], [one, dict(two, start="")],
        ):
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
            """const __ENV={APP_IPS:"10.0.0.1 10.0.0.2",GENERATOR:"1",VUS:"1",URDR_SUMMARY:"summary.json",URDR_START:"100.123"};
        """
            + source
            + """
        const metrics={checks:{values:{passes:4,fails:0}}};
        const incomplete=JSON.parse(handleSummary({metrics})["summary.json"]);
        if(incomplete.complete !== false)throw Error("incomplete");
        for (const op of ops) {
            metrics["http_req_duration{scenario:vus_1,op:"+op+"}"]={values:{count:1,med:1,"p(95)":2,"p(99)":3}};
            metrics["checks{scenario:vus_1,check:"+op+"}"]={values:{fails:0}};
        }
        const result=JSON.parse(handleSummary({metrics})["summary.json"]);
        if (!result.complete || result.start !== "100.123" || result.generator !== 1 || result.passed !== 4 || result.failed !== 0) throw Error("bad summary");
        console.log(result.summary);
        """
        )
        out = subprocess.check_output(["node"], input=js, text=True)
        self.assertIn("checks: 4 passed, 0 failed", out)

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
