// Run the k6 summary locally without the k6 runtime or an HTTP server.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

const source = readFileSync(new URL("./cart.js", import.meta.url), "utf8")
  .replace(/^import .* from "k6.*";$/gm, "");
globalThis.__ENV = { APP_IPS: "192.0.2.1", GENERATOR: "1", VUS: "1,8" };
const { handleSummary } = await import("data:text/javascript," + encodeURIComponent(source));

test("Fleet receives exactly one result after all operations at all levels", () => {
  const metrics = { checks: { values: { passes: 8, fails: 0 } } };
  const markers = () => handleSummary({ metrics }).stdout.split("\n").filter((line) => line.startsWith("URDR_RESULT"));
  for (const vus of [1, 8]) {
    for (const op of ["CreateCart", "AddItem", "GetCart", "GetTotals"]) {
      metrics[`http_req_duration{scenario:vus_${vus},op:${op}}`] = {
        values: { count: 1, med: 1, "p(95)": 2, "p(99)": 3 },
      };
      assert.deepEqual(markers(), []);
      metrics[`checks{scenario:vus_${vus},check:${op}}`] = { values: { fails: 0 } };
    }
  }
  assert.deepEqual(markers(), ["URDR_RESULT generator=1 checks: 8 passed, 0 failed"]);
  delete metrics.checks;
  assert.deepEqual(markers(), []);
});
