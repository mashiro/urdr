import unittest

from drain import cleared, paired, stable, gaps


class Drain(unittest.TestCase):
    def test_only_positive_target_specific_confirmation(self):
        ok = "4  ---- Successfully excluded. It is now safe to remove this process from the cluster."
        self.assertTrue(cleared(ok, "4"))
        for line in ("", ok.replace("4", "14"), "WARNING: not safe", ok+"\nWARNING: coordinator"):
            self.assertFalse(cleared(line, "4"))

    def test_all_same_keys_replicated(self):
        old = {"a": ["1", "4"], "b": ["2", "3"]}
        for a in (["1"], ["1", "1"], ["1", "4"], ["1", "5"]):
            self.assertFalse(paired(old, old | {"a": a}, set("123")))
        self.assertFalse(paired(old, {"a": ["1", "2"]}, set("123")))
        self.assertTrue(paired(old, old | {"a": ["1", "2"]}, set("123")))

    def test_no_stop_with_remaining_roles_or_wrong_coordinators(self):
        roles = {k: ["coordinator", "storage"] for k in "123"}
        row = dict(roles=roles | {"4": []}, storage=dict.fromkeys("123"),
                   connection="c@1,2,3", full=True, health="healthy", partitions=5,
                   moving=dict(in_queue_bytes=0, in_flight_bytes=0))
        def allowed(s):
            return stable([s]*3, "c@1,2,3", "4", "drained")
        self.assertTrue(allowed(row))
        for change in (dict(connection="c@1,2,4"), dict(full=False), dict(moving={}),
                       dict(roles=roles | {"4": ["log"]}), dict(partitions=1)):
            self.assertFalse(allowed(row | change))

    def test_gaps_span_boundaries_and_sort_vus(self):
        self.assertEqual(gaps([21, 18, 22, 9], 20, 22), 3)
        self.assertEqual(gaps([18, 21, 22], 22, 23), 1)

    def test_misses_and_bad_lag_reject_clean_continuity(self):
        from drain_report import phase
        metrics = {
            "cycle_starts{phase:pre}": {"count": 1200},
            "cycle_completions{phase:pre}": {"count": 1200},
            "checks{phase:pre,check:AddItem}": {"passes": 1200},
            "checks{phase:pre,check:CreateCart}": {"passes": 120},
            "checks{phase:pre}": {"fails": 0, "passes": 3720},
            "http_req_failed{phase:pre}": {"passes": 0},
            "start_lag_ms{phase:pre}": {"p(99)": 20},
            "http_req_duration{phase:pre,op:AddItem}": {"p(95)": 1, "p(99)": 2},
        }
        self.assertTrue(phase(metrics, "pre", 20)["clean"])
        for k, v in (("cycle_starts", {"count": 1199}), ("start_lag_ms", {"p(99)": 21}),
                     ("http_req_failed", {"passes": 1})):
            self.assertFalse(phase(metrics | {k+"{phase:pre}": v}, "pre", 20)["clean"])

    def test_completed_cli_read_once_while_waiting_for_placement(self):
        from contextlib import redirect_stdout
        from unittest.mock import Mock, patch
        import drain

        cli = Mock(returncode=0)
        cli.communicate.side_effect = [("4  ---- Successfully excluded. It is now safe to remove this process from the cluster.",)]
        proc = Mock()
        proc.poll.return_value = None
        row = dict(connection="c@1,2,3", storage={"4": [5, 6]}, time=10)
        with (patch.object(drain.r, "cluster", "c@1,2,3", create=True),
              patch.object(drain.time, "sleep"), patch.object(drain.time, "time", return_value=40),
              patch.object(drain, "post", return_value={"cartId": "x"}),
              patch.object(drain, "add"), patch.object(drain.online, "sample", return_value=row),
              patch.object(drain.subprocess, "Popen", return_value=cli),
              patch.object(drain, "stable", side_effect=lambda *a: a[-1] == "before"),
              patch.object(drain.r, "docker") as docker, redirect_stdout(None)):
            with self.assertRaises(AssertionError):
                drain.observe(0, {}, "4", [], proc)
            cli.communicate.assert_called_once()
            docker.assert_not_called()

    def test_initial_four_still_requires_a_seed_key_on_db4(self):
        from drain import occupied
        self.assertFalse(occupied({"k": ["1", "3"]}, set("123"), "4"))
        self.assertFalse(occupied({"k": ["4", "4"]}, set("123"), "4"))
        self.assertTrue(occupied({"k": ["4", "2"]}, set("123"), "4"))

    def test_retained_run_needs_safe_stop_replay_and_audit(self):
        from contextlib import redirect_stdout
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from drain_report import report

        log = Path("raw/drain/run.log").read_text()
        with TemporaryDirectory() as tmp, redirect_stdout(None):
            path = Path(tmp, "run.log")
            path.write_text(log)
            report(path)
            for marker in ("Successfully excluded", "replay OK", "durable OK", "retry SQL 2|2"):
                self.assertIn(marker, log)
                path.write_text(log.replace(marker, "missing"))
                with self.assertRaises(AssertionError):
                    report(path)
