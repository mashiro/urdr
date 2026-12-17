import json
import unittest
from unittest.mock import patch
from contextlib import redirect_stdout
from io import StringIO

import stop_probe as probe


class Stop(unittest.TestCase):
    def test_init_only_on_fdb_server(self):
        with (patch.object(probe.r, "start") as launch,
              patch.object(probe.r, "base", "172.21.0.", create=True),
              patch.object(probe.r, "cluster", "example", create=True)):
            probe.r.db(4)
            self.assertNotIn("--init", launch.call_args.args)
            probe.r.db(4, init=True)
            args = launch.call_args.args
            self.assertLess(args.index("--init"), args.index(probe.r.image))
            self.assertIn("exec fdbserver ", args[-1])

    def test_record_real_state_even_for_kill(self):
        for code in (0, 137, 143):
            state = dict(Status="exited", Running=False, ExitCode=code, OOMKilled=False)
            out = StringIO()
            with (patch.object(probe.r, "docker", side_effect=["db4", json.dumps(state)]) as docker,
                  redirect_stdout(out)):
                probe.record_stop("db4", timeout=10)
            self.assertEqual(docker.call_args_list[0].args, ("stop", "--timeout", "10", "db4"))
            self.assertIn("state "+json.dumps(state), out.getvalue())

    def test_retained_exit_matches_docker_events_and_pid_tree(self):
        from pathlib import Path
        import re

        for name, code, signals in (("direct", 137, ["15", "9"]),
                                    ("init", 143, ["15"]), ("live", 143, ["15"])):
            log = Path("raw/stop", name+".log").read_text()
            state = json.loads(re.search(r"^state (.+)$", log, re.M)[1])
            self.assertEqual(state["ExitCode"], code)
            self.assertFalse(state["OOMKilled"] or state["Running"])
            self.assertEqual(re.findall(r" kill signal=(\d+)", log), signals)
            self.assertIn(" die signal= exit="+str(code), log)
            if name == "direct":
                self.assertRegex(log, r"(?m)^1 +0 fdbserver ")
            else:
                self.assertRegex(log, r"(?m)^1 +0 docker-init ")
                self.assertRegex(log, r"(?m)^ +[2-9]\d* +1 fdbserver ")
