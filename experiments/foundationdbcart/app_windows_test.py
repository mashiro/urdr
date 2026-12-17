import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import app_budget as b
import app_windows as w


class Windows(unittest.TestCase):
    def test_saved_windows(self):
        for name in ("full1", "base1", "base2", "full2"):
            rows = w.parse((b.RAW / f"windows-{name}.log").read_text())
            self.assertEqual([r["vus"] for r in rows], [32, 128, 256, 32, 32])
            for row in rows:
                self.assertEqual("http" in row, name.startswith("full"))
                self.assertAlmostEqual(sum(row["parts"].values()), row["cycle"])

    def test_pressure(self):
        import windows_run as runner
        with patch.object(runner.experiment, "docker", return_value=(
            "100.00 123.00\n/proc/pressure/memory:full avg10=0.00 total=1234\n"
            "/proc/pressure/cpu:some avg10=0.00 total=1111")):
            self.assertEqual(runner.pressure(), {"uptime": 100.0, "memory_full": 1234,
                                                "cpu_some": 1111})
    def test_runner_command(self):
        import windows_run as runner
        command = runner.command(["docker", "run", "--pull=never", "-v", "/cart.js:/cart.js:ro",
                                  "grafana/k6:2.4.0",
                                  "run", "--no-usage-report", "/cart.js"])
        self.assertIn("--pull=never", command)
        self.assertIn("--no-usage-report", command)
        self.assertEqual(command[-1], "/app_windows.js")
        self.assertIn("cpu_start", command[command.index("-c") + 1])
        self.assertIn("/cart.js:/cart.js:ro", command)

    def test_snapshot(self):
        import windows_run as runner
        with patch.object(runner.experiment, "docker", return_value='{"test":{}}\nusage_usec 5'):
            result = runner.snapshot()
        self.assertEqual(result["cpu"]["api"]["usage_usec"], 5)
        self.assertEqual(result["cpu"]["db3"]["usage_usec"], 5)
        self.assertEqual(result["rpc"], [{"test": {}}])

    def setUp(self):
        self.budget = b.Budget(10, 1, 1, [1, 10, 10, 10, 11, 11, 20],
                               [50, 500, 100, 100, 110, 330, 100])
        self.http = {"iteration": [10, 98]}
        for op, n in zip(b.APP, self.budget.counts):
            self.http[op] = {
                key: [n, value] for key, value in zip(
                    w.TIMINGS, [26, 3, 2, 0, 1, 24, 1], strict=True)
            }

    def test_exclusive_cycle(self):
        parts = w.parts(self.budget, self.http, 22)
        self.assertAlmostEqual(sum(parts.values()), 100)
        self.assertAlmostEqual(parts["blocked"], 9.3)
        self.assertAlmostEqual(parts["iteration_other"], 8.1)
        self.assertAlmostEqual(parts["http_other"], 5.6)
        self.assertEqual(parts["commit_other"], 11)
        self.assertEqual(parts["window"], 2)

    def test_missing_samples_or_inconsistent_timing(self):
        for field, pair in (("waiting", [9, 24]), ("duration", [10, 27]),
                            ("blocked", [10, float("nan")])):
            with self.subTest(field=field), self.assertRaises(ValueError):
                w.parts(self.budget, {**self.http, "AddItem": {
                    **self.http["AddItem"], field: pair}}, 22)

    def test_cpu_delta(self):
        a = w.cpu("usage_usec 5\nnr_periods 10\nnr_throttled 1\nthrottled_usec 3")
        z = w.cpu("usage_usec 8\nnr_periods 14\nnr_throttled 2\nthrottled_usec 4")
        self.assertEqual(w.throttle(a, z)["period_pct"], 25)
        self.assertIsNone(w.throttle({}, z))
        self.assertIsNone(w.throttle(a, a)["period_pct"])
        with self.assertRaises(ValueError):
            w.throttle(z, a)

    def test_old_logs_and_truncation(self):
        raw = (b.RAW / "future-history.log").read_text()
        parsed = w.parse(raw)
        self.assertEqual(len(parsed), 5)
        self.assertEqual(parsed[0]["tails_ms"]["AddItem"], [20.25, 32.53])
        self.assertEqual(parsed[0]["receipts"], 89367)
        self.assertEqual(parsed[0]["checks"], 188009)
        self.assertAlmostEqual(parsed[0]["adds_per_second"], 60643 / 30)
        self.assertAlmostEqual(parsed[0]["http_per_second"], 188009 / 30)
        self.assertAlmostEqual(parsed[0]["transaction_ms"]["callback"], 1.555, places=3)
        self.assertIsNone(parsed[0]["pressure_pct"])
        with self.assertRaises(ValueError):
            w.parse(raw.replace("2021.4", "2020.0", 1))
        with self.assertRaises(ValueError):
            w.parse(raw.split("stage 5 ")[0])
        with self.assertRaises(ValueError):
            w.parse(raw + "\nhttp {}\n")

    def test_augmented_log(self):
        raw = (b.RAW / "future-fresh.log").read_text()
        blocks = raw.split("\nstage ")
        for index, row in enumerate(b.local_rows("future-fresh", raw), 1):
            n, writes = row.adds, row.counts[0]
            counts = [writes - n, n, n, n, writes, writes, 2 * n]
            http = {"iteration": [n, 98]}
            for op, count in zip(b.APP, counts):
                http[op] = {k: [count, v] for k, (_, v) in self.http[op].items()}
            blocks[index] += "\nhttp " + json.dumps(http) + "\n"
            for key, scale in (("before", 1), ("after", 2)):
                counters = {"cpu": {"api": {}, "storage": {}}, "apps": [{}], "rpc": [{}]}
                for op, count in zip(b.OPS, counts, strict=True):
                    layer = "apps" if op in b.APP else "rpc"
                    counters[layer][0][op] = {
                        "Calls": count * scale, "Nanoseconds": count * scale * 12000000}
                blocks[index] += key + " " + json.dumps(counters) + "\n"
            blocks[index] += "cpu_start unavailable\ncpu_end unavailable\n"
        enriched = "\nstage ".join(blocks) + 'pressure_pct {"memory_full":2.5}\n'
        result, = w.parse(enriched, "future-fresh")
        self.assertEqual(result["pressure_pct"]["memory_full"], 2.5)
        self.assertEqual(result["handlers"]["AddItem"]["count"], n)
        self.assertAlmostEqual(result["http_ms_per_add"]["waiting"], 24 * (2 + writes / n))
        self.assertIsNone(result["cpu"]["k6"])
        self.assertAlmostEqual(sum(result["parts"].values()), result["cycle"])
        with self.assertRaises(ValueError):
            w.parse(enriched.replace("after {", "missing {", 1), "future-fresh")

    def test_legacy_return_comparison(self):
        rows = w.parse((b.RAW / "local-app.log").read_text(), "local-app")
        with patch("builtins.print") as output:
            w.report(rows)
        self.assertEqual(json.loads(output.call_args.args[0])["stages"], [1, 8])

    def test_build_overlay(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            target = out / "overlay.json"
            target.write_text('{"Replace":{"/repo/old":"/out/old"}}')
            w.instrument(out)
            self.assertEqual(len(json.loads(target.read_text())["Replace"]), 3)
            self.assertEqual((out / "main.go").read_text().count("monitored("), 2)

    def test_cart_summary(self):
        # Execute only the options and summary with stubbed k6 imports.
        subprocess.run(["node", "--input-type=module", "-e", r"""
import {readFileSync} from "node:fs";
import assert from "node:assert/strict";
const source = path => readFileSync(path, "utf8");
const url = js => "data:text/javascript;base64," + Buffer.from(js).toString("base64");
globalThis.__ENV = {VUS:"32", APP_IPS:"api", GENERATOR:"2"};
const cart = source("../../tests/load/cart.js").replace(/^import .*from "k6.*";$/gm,"");
const mod = await import(url(source("app_windows.js").replace("./cart.js", url(cart))));
assert.equal(typeof mod.default, "function");
assert.ok(mod.options.summaryTrendStats.includes("avg"));
const metrics = {checks:{values:{passes:31,fails:0}},iteration_duration:{values:{count:10,avg:40}}};
for (const key of Object.keys(mod.options.thresholds)) {
  if (key === "checks") continue;
  metrics[key] = {values:{avg:2,med:1,"p(95)":3,"p(99)":4,count:key.includes("CreateCart")?1:10,fails:0}};
}
const output = mod.handleSummary({metrics}).stdout;
assert.ok(output.includes("URDR_RESULT generator=2 checks: 31 passed, 0 failed"));
const stats = JSON.parse(output.split("\nhttp ")[1]);
assert.deepEqual(stats.GetTotals.connecting,[10,2]);
assert.deepEqual(stats.CreateCart.waiting,[1,2]);
assert.deepEqual(stats.iteration,[10,40]);
assert.equal(Object.keys(stats.AddItem).length,7);
"""], check=True)
