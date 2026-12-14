"""Exercise actual mise and pitchfork in a private local home, without SkyPilot."""

import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest


class Lifecycle(unittest.TestCase):
    def exercise(self, mode):
        directory = self.enterContext(tempfile.TemporaryDirectory(dir="/tmp"))
        root = Path(directory)
        for f in ("node.py", "service.sh", "runtime.sh", "collector.toml"):
            shutil.copy(f, root)
        (root / "mise.toml").write_text("""
[daemons.otelop]
run = "bash service.sh otelop"
ready_output = "receiver ready"
""")
        (root / "run.sh").write_text("""
trap 'test -e drained || exit 4; echo flushed >> order; exit 0' TERM
echo $$ > receiver.pid
echo "receiver ready"
while :; do sleep 0.1; done
""")
        collector = root / "otelcol"
        code = """#!/bin/bash
test -s receiver.pid || exit 3
echo $$ > collector.pid
echo "$OTEL_RESOURCE_ATTRIBUTES" > identity
trap 'touch drained; echo drained >> order; exit 0' TERM
echo 'Everything is ready'
while :; do sleep 0.1; done
"""
        if mode == "flush":
            code = code.replace("exit 0' TERM", "exit 7' TERM")
        if mode == "startup":
            code = code.replace("Everything is ready", "Still starting")
        collector.write_text(code)
        collector.chmod(0o700)
        # Exercise the deployed setup and run scripts with cached executables.
        (root / "install.sh").write_text("exit 0")
        (root / "collector.sh").write_text("exit 0")
        (root / ".tools").mkdir()
        for tool in ("mise", "pitchfork"):
            (root / ".tools" / tool).symlink_to(shutil.which(tool))
        (root / ".tools/otelop").symlink_to("/usr/bin/true")
        output = root / "urdr-results"
        env = dict(
            PATH=str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"],
            HOME=directory, LOAD_ROLE="otelop", HOST_OTLP="self",
            SKYPILOT_NODE_IPS="127.0.0.1", SKYPILOT_NODE_RANK="0", MISE_OFFLINE="1",
            PITCHFORK_STATE_DIR=str(root / "unrelated"), XDG_STATE_HOME=str(root / "unrelated"),
        )
        subprocess.run(["bash", "runtime.sh", "setup"], cwd=root, env=env, check=True)
        with subprocess.Popen(["bash", "runtime.sh", "run"], cwd=root, env=env) as proc:
            try:
                deadline = time.monotonic() + 25
                ready = root / "identity" if mode == "startup" else output / "ips.txt"
                while not ready.exists():
                    if proc.poll() is not None or time.monotonic() > deadline:
                        self.fail("daemons did not become ready")
                    time.sleep(0.1)
                pids = [int((root / f"{name}.pid").read_text()) for name in ("receiver", "collector")]
                if mode == "clean":
                    logs = subprocess.check_output(
                        ["bash", "runtime.sh", "logs", "collector"],
                        cwd=root, env=env, text=True, timeout=8,
                    )
                    self.assertIn("Everything is ready", logs)
                if mode == "crash":
                    os.kill(pids[1], signal.SIGKILL)
                elif mode in ("interrupt", "startup"):
                    proc.terminate()
                else:
                    (output / "stop").touch()
                self.assertEqual(proc.wait(timeout=20) == 0, mode == "clean")
            finally:
                if proc.poll() is None:
                    proc.terminate()
        self.assertFalse((root / "unrelated").exists())
        self.assertIn("service.instance.id=otelop-0", (root / "identity").read_text())
        if mode == "startup":
            self.assertFalse((output / "ips.txt").exists())
        for pid in pids:
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        self.assertEqual((output / "done").exists(), mode == "clean")
        self.assertEqual((output / "failed").exists(), mode != "clean")
        if mode != "crash":
            self.assertEqual((root / "order").read_text().splitlines(), ["drained", "flushed"])

    def test_lifecycle(self):
        for mode in ("clean", "crash", "flush", "interrupt", "startup"):
            with self.subTest(mode=mode):
                self.exercise(mode)


if __name__ == "__main__":
    unittest.main()
