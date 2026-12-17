import subprocess
import unittest
from system_eval import budget, TRIAL, SAMPLE


class SystemTest(unittest.TestCase):
    def test_stops(self):
        for initial in (False, True):
            values = [(15 if initial else 13)*1024**2, 15,
                      (3584 if initial else 1024)*1024, 0.99 if initial else 4.99,
                      (15 if initial else 13)*1024**2]
            budget(*values, initial)
            for i in range(5):
                bad = values.copy()
                bad[i] += 0.01 if i == 3 else -1
                with self.assertRaises(SystemExit):
                    budget(*bad, initial)

    def test_shell(self):
        for script in (TRIAL, SAMPLE):
            subprocess.run(["bash", "-n"], input=script, text=True, check=True)

    def test_pressure_aborts_and_removes_only_owned_resources(self):
        from pathlib import Path
        import os
        import tempfile
        from unittest.mock import patch
        import system_eval as runner

        calls = []

        def local(*args):
            calls.append(args)
            if args[:3] == ("docker", "image", "inspect"):
                return "sha256:" + ("b2c50fa27daf" if args[3] == runner.IMAGE else "4ea94de574c1")
            if args[0] == "go":
                return directory
            if args[:3] == ("docker", "volume", "create"):
                return "owned-socket"
            if args[:2] == ("docker", "run"):
                self.assertIn("--network=none", args)
                self.assertIn("--pull=never", args)
                return "owned-cid"
            self.fail(args)

        with tempfile.TemporaryDirectory() as directory:
            lock = Path(directory) / "load.lock"
            lock.touch()
            binding = Path(directory) / f"{runner.MODULE}@{runner.VERSION}/go.mod"
            binding.parent.mkdir(parents=True)
            binding.touch()
            with (patch.dict(os.environ, LOAD_LOCK=str(lock)),
                  patch.object(Path, "is_socket", return_value=True),
                  patch.object(runner.shutil, "disk_usage") as space,
                  patch.object(runner, "read", local),
                  patch.object(runner, "watch") as watch,
                  patch.object(runner, "sample", side_effect=SystemExit("pressure")),
                  patch.object(runner.subprocess, "run") as cleanup):
                space.return_value.free = 16 * 1024**3
                with self.assertRaisesRegex(SystemExit, "pressure"):
                    runner.run("base")
                watch.assert_called_once()
                self.assertEqual([c.args[0] for c in cleanup.call_args_list], [
                    ["docker", "rm", "-fv", "owned-cid"],
                    ["docker", "volume", "rm", "owned-socket"],
                ])
                self.assertEqual(sum(c[:2] == ("docker", "run") for c in calls), 1)

    def test_split_budget_and_scope(self):
        import system_eval as r
        self.assertEqual(r.phases("base", True), ((2048, 0), (1536, 512)))
        self.assertEqual(r.phases("kill-gateway", True), r.phases("base", True))
        for arm in r.ARMS:
            self.assertEqual(r.phases(arm, False), ((2048, 512),))
            if arm not in ("base", "kill-gateway"):
                with self.assertRaises(ValueError):
                    r.phases(arm, True)
        for limits in r.phases("base", True):
            budget(16<<20, 16, 3145728, 0.99, 16<<20, True, limits)
            with self.assertRaises(SystemExit):
                budget(16<<20, 16, 3145727, 0.99, 16<<20, True, limits)
            with self.assertRaises(SystemExit):
                budget(16<<20, 16, 3145728, 1, 16<<20, True, limits)

    def test_split_teardown_and_stop(self):
        import system_eval as r
        from unittest.mock import patch
        events = []
        def phase(stack, limits, *args):
            events.append(limits)
            stack.callback(events.append, "removed")
        with (patch.object(r, "watch", side_effect=lambda: events.append("admit")),
              patch.object(r, "stage", phase)):
            r.split_smoke("base", "cache", "out")
        self.assertEqual(events, ["admit", (2048,0), "removed", "admit", (1536,512), "removed"])
        with (patch.object(r, "watch") as watch,
              patch.object(r, "stage", side_effect=SystemExit("pressure"))):
            with self.assertRaises(SystemExit):
                r.split_smoke("base", "cache", "out")
            watch.assert_called_once()

    def test_split_oom(self):
        import system_eval as r
        r.check_oom("oom 0\noom_kill 0")
        for value in ("oom 1\noom_kill 0", "oom 0\noom_kill 1", ""):
            with self.assertRaises(SystemExit):
                r.check_oom(value)

    def test_real_stage_arguments(self):
        from contextlib import ExitStack
        from unittest.mock import patch
        import system_eval as r

        for limits, script, memory in [
            ((2048,0), r.BUILD, ["2048m"]),
            ((1536,512), r.EXECUTE, ["1536m", "512m"]),
            (r.STANDARD, r.TRIAL, ["2048m", "512m"]),
        ]:
            with (patch.object(r, "read", return_value="socket"),
                  patch.object(r, "container", return_value="cid") as create,
                  patch.object(r, "sample") as sample,
                  patch.object(r.subprocess, "run") as run,
                  patch.object(r.subprocess, "Popen") as execute,
                  ExitStack() as stack):
                run.return_value.returncode = 0
                execute.return_value.poll.return_value = 0
                execute.return_value.returncode = 0
                r.stage(stack, limits, "base", "cache", "out")
                self.assertEqual([c.args[2] for c in create.call_args_list], memory)
                self.assertEqual(execute.call_args.args[0][-1], script)
                self.assertEqual(sample.call_args_list[0].kwargs, dict(initial=True, limits=limits))
                if not limits[1]:
                    self.assertIsNone(create.call_args.args[1])
                    self.assertNotIn("exec /out/systemtest", script)
                if script == r.EXECUTE:
                    self.assertIn("out:/out:ro", create.call_args_list[0].args)
                    self.assertNotIn("go build", script)
