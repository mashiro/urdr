// One deterministic slot per offered AddItem. Open-loop deadlines stay tied
// to the scenario clock, even if a VU's previous request is still outstanding.
import http from "k6/http";
import exec from "k6/execution";
import { check, sleep } from "k6";
import { Counter } from "k6/metrics";

const rate = Number(__ENV.RATE);
const base = Number(__ENV.BASE);
const total = 50 * rate;
const lanes = Math.min(total, 2048);
const unsent = new Counter("capacity_unsent");
export const options = {
  scenarios: {
    add: {
      executor: "per-vu-iterations", vus: lanes, iterations: Math.ceil(total / lanes),
      maxDuration: "60s", gracefulStop: "5s",
    },
  },
  systemTags: ["status", "method", "name", "scenario", "error_code", "expected_response"],
};
let previous = -1;
export default function () {
  const index = __VU - 1 + lanes * __ITER;
  if (index >= total) return;
  const id = "cart" + String(((base + index) * 10368889) % 16777216).padStart(8, "0");
  const start = exec.scenario.startTime;
  if (index === 0) console.log("START", start);
  const due = 1000 * index / rate;
  let wait;
  while ((wait = due - (Date.now() - start)) > 0) sleep(wait / 1000);
  const sent = Date.now() - start;
  if (previous > due || sent - due > 50 || sent >= (due < 10000 ? 10000 : 50000)) {
    const reason = previous > due ? "busy" : "late";
    unsent.add(1, { reason });
    console.log(index, id, sent, sent, reason);
    return;
  }
  const res = http.post(__ENV.APP + "/add/" + id, null,
    { timeout: "3s", redirects: 0, tags: { name: "AddItem" } });
  previous = Date.now() - start;
  const ok = check(res, { AddItem: r => r.status === 200 && !!r.body });
  console.log(index, id, sent, previous, ok ? res.body : res.status === 0 ? "unknown" : "error");
}

export function handleSummary(data) {
  const sent = data.metrics.http_reqs?.values.count || 0;
  const skipped = data.metrics.capacity_unsent?.values.count || 0;
  return { stdout: "END " + (sent + skipped) + "\n" };
}
