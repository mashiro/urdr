import contextlib
import copy
import io
import subprocess
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import plan


class Checks(unittest.TestCase):
    def test_layout(self):
        for counts in [(1, 1, 1), (2, 4, 1), (4, 16, 16)]:
            cfg = copy.deepcopy(plan.CONFIG)
            for role, count in zip(("k6", "app", "db"), counts):
                cfg[role]["count"] = count
            plan.validate(cfg)
            for role in plan.ROLES:
                task = plan.task_for(
                    cfg,
                    role,
                    "eu-west-3",
                    "eu-west-3c",
                    {"db": ["10.0.0.1"], "app": ["10.0.0.2"]},
                    "secret",
                )
                res = next(iter(task.resources))
                self.assertEqual(task.num_nodes, cfg[role]["count"])
                self.assertEqual(res.instance_type, cfg[role]["type"])
                self.assertEqual(res.zone, "eu-west-3c")
                self.assertTrue(res.use_spot)
                self.assertEqual(
                    res.to_yaml_config()["autostop"],
                    dict(idle_minutes=60, down=True, wait_for="none"),
                )
                self.assertEqual(bool(task.secrets), role != "k6")

    def test_payload(self):
        for role in plan.ROLES:
            task = plan.task_for(
                plan.CONFIG,
                role,
                "eu-west-3",
                "eu-west-3c",
                {"db": ["10.0.0.1"], "app": ["10.0.0.2"]},
                "dummy",
            )
            payload = plan.LocalSky.payload(task, "urdr-check-" + role)
            self.assertTrue(payload["quiet_optimizer"])
            self.assertIn("idle_minutes: 60", payload["task"])
            self.assertIn("wait_for: none", payload["task"])
            self.assertIn("workdir:", payload["task"])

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
            patch.dict("os.environ", LOAD_BUNDLE="."),
            patch("signal.signal"),
            patch.object(plan, "run") as launch,
            contextlib.redirect_stdout(io.StringIO()) as output,
        ):
            launch.side_effect = lambda *_: self.assertIn(
                "Estimated run:", output.getvalue()
            )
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
        for fail in (None, "db", "app", "k6", "logs", "down"):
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
            if fail == "down":
                fake.down.side_effect = [
                    RuntimeError("first cleanup failed"),
                    None,
                    None,
                ]
            try:
                with (
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    plan.run(plan.CONFIG, "eu-west-3", "eu-west-3c", fake)
                self.assertIsNone(fail)
            except RuntimeError as e:
                if fail == "down":
                    self.assertIn("Verify cleanup", str(e))
                elif fail == "logs":
                    self.assertEqual(str(e), "k6 job failed")
                else:
                    self.assertEqual(str(e), "launch failed")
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
        for f in Path(".").glob("*/*.sh"):
            subprocess.run(["shellcheck", str(f)], check=True)
        subprocess.run(
            ["node", "--input-type=module", "--check"],
            input=Path("../cart.js").read_bytes(),
            check=True,
        )


if __name__ == "__main__":
    unittest.main()
