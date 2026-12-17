// A k6 workload against the dedicated load server over Connect's JSON
// protocol: mise run load starts the server and runs it.
//
// Each virtual user adds items to its own carts. The default workload reads
// the cart and its inline summary. The two aggregate workloads read a SKU
// across carts, with or without waiting for the last command's token.
// Each VUS level runs for DURATION and reports per-operation latency.

// Environment (k6 -e NAME=value):
//
//	APP_IPS   space-separated private addresses of distributed replicas
//	GENERATOR unique zero-based k6 node index when APP_IPS is set
//	URDR_SUMMARY  optional path for a distributed generator's JSON report
//	URDR_START    Unix seconds just before starting that generator
//	BASE_URL  the server (http://127.0.0.1:8080)
//	VUS       the concurrency levels, comma-separated (1,8,32)
//	DURATION  how long each level runs, in seconds or minutes (20s)
//	MODE      cart (default), aggregate (current projection), or await (read after write)
//	ITEMS     the items added to a cart before the next one (10)
//	COMMAND_IDS  1 to send a command id with each command, as a client that
//	             retries safely does; the server then records each outcome

import http from "k6/http";
import { check } from "k6";

const servers = __ENV.APP_IPS
  ? __ENV.APP_IPS.split(/\s+/).map((ip) => `http://${ip}:8080`)
  : [__ENV.BASE_URL || "http://127.0.0.1:8080"];
const generator = Number(__ENV.GENERATOR || 0);
const prefix = __ENV.APP_IPS ? `g${generator}-` : "";
const levels = (__ENV.VUS || "1,8,32").split(",").map(Number);
const duration = __ENV.DURATION || "20s";
const items = Number(__ENV.ITEMS || 10);
const commandIDs = __ENV.COMMAND_IDS === "1";
const mode = __ENV.MODE || "cart";
if (!["cart", "aggregate", "await"].includes(mode)) {
  throw new Error("MODE must be cart, aggregate or await");
}
const reads = mode === "cart" ? ["GetCart", "GetTotals"] : ["GetSkuTotals"];
const ops = ["CreateCart", "AddItem", ...reads];

// seconds parses a duration such as 20s or 2m.
function seconds(d) {
  const m = /^(\d+)(s|m)$/.exec(d);
  if (!m) throw new Error(`DURATION ${d}: want a number of seconds (20s) or minutes (2m)`);
  return Number(m[1]) * (m[2] === "m" ? 60 : 1);
}

const runFor = seconds(duration);
const gracefulStop = 5;

// One scenario for each level, each starting when the one before has
// stopped. The empty thresholds make k6 keep each operation's metrics at
// each level for the summary.
const scenarios = {};
const thresholds = { checks: ["rate==1"] };
levels.forEach((vus, i) => {
  const name = `vus_${vus}`;
  scenarios[name] = {
    executor: "constant-vus",
    vus,
    duration,
    gracefulStop: `${gracefulStop}s`,
    startTime: `${i * (runFor + gracefulStop)}s`,
  };
  for (const op of ops) {
    thresholds[`http_req_duration{scenario:${name},op:${op}}`] = [];
    thresholds[`checks{scenario:${name},check:${op}}`] = [];
  }
});

export const options = {
  scenarios,
  thresholds,
  summaryTrendStats: ["med", "p(95)", "p(99)", "count"],
};

const params = {
  headers: { "Content-Type": "application/json", "Connect-Protocol-Version": "1" },
};

// call calls one of LoadService's methods and returns the response, or
// null when the call failed its check.
function call(op, req, ok) {
  if (commandIDs && (op === "CreateCart" || op === "AddItem")) {
    req.commandId = `${prefix}${__VU}-${__ITER}-${op}-${Date.now()}`;
  }
  const baseURL = servers[(generator + __VU - 1 + __ITER) % servers.length];
  const res = http.post(`${baseURL}/urdrtest.load.v1.LoadService/${op}`, JSON.stringify(req), {
    ...params,
    tags: { op },
  });
  const body = res.status === 200 ? res.json() : null;
  const passed = check(res, { [op]: () => body !== null && (!ok || ok(body)) });
  return passed ? body : null;
}

// The cart this virtual user is filling, and how many items it has.
let cart = null;
let added = 0;
// Every VU owns its SKUs across successive carts, so it knows the exact
// number of units it has written even when other users are adding items.
const written = new Map();
const seen = new Map();

export default function () {
  if (cart === null || added >= items) {
    const created = call("CreateCart", {}, (b) => b.cartId);
    if (created === null) return;
    cart = created.cartId;
    added = 0;
  }
  const sku = `${prefix}sku-${__VU}-${added % 3}`;
  const result = call("AddItem", { cartId: cart, sku, quantity: 1 }, (b) => mode !== "await" || !!b.token);
  if (result === null) return;
  added++;
  if (mode === "cart") {
    call("GetCart", { cartId: cart }, (b) => Object.values(b.lines || {}).reduce((a, q) => a + q, 0) === added);
    call("GetTotals", { cartId: cart }, (b) => b.items === added);
    return;
  }

  const units = (written.get(sku) || 0) + 1;
  written.set(sku, units);
  const req = mode === "await" ? { sku, after: result.token } : { sku };
  call("GetSkuTotals", req, (b) => {
    // Proto JSON encodes int64 as a string and can omit zero.
    const count = Number(b.items ?? 0);
    if (mode === "await") return count === units;
    // The projection may lag. With additions only, it cannot go backwards.
    const previous = seen.get(sku) || 0;
    seen.set(sku, count);
    return count >= previous && count <= units;
  });
}

// handleSummary prints a table of each operation at each level: requests
// per second over the level's duration, latency percentiles, and the
// requests that failed their check (an error, or a wrong response).
export function handleSummary(data) {
  const m = data.metrics;
  const ms = (v) => `${v.toFixed(2)}ms`;
  const rows = [["vus", "op", "req/s", "p50", "p95", "p99", "failed"]];
  for (const vus of levels) {
    for (const op of ops) {
      const tags = `{scenario:vus_${vus},op:${op}}`;
      const d = m[`http_req_duration${tags}`];
      if (!d || d.values.count === 0) continue;
      const checks = m[`checks{scenario:vus_${vus},check:${op}}`];
      if (!checks) continue;
      const failed = checks.values.fails;
      rows.push([
        String(vus),
        op,
        (d.values.count / runFor).toFixed(1),
        ms(d.values.med),
        ms(d.values["p(95)"]),
        ms(d.values["p(99)"]),
        String(failed),
      ]);
    }
  }
  const widths = rows[0].map((_, i) => Math.max(...rows.map((r) => r[i].length)));
  const lines = rows.map((r) => r.map((c, i) => (i < 2 ? c.padEnd(widths[i]) : c.padStart(widths[i]))).join("  "));
  lines.unshift(`mode: ${mode}`);
  const complete = rows.length === 1 + levels.length * ops.length;
  if (__ENV.APP_IPS && !complete) lines.push(`Incomplete summary for generator ${generator}`);
  const c = m.checks?.values ?? { passes: 0, fails: 0 };
  lines.push("", `checks: ${c.passes} passed, ${c.fails} failed`);
  if (__ENV.APP_IPS) lines.unshift(`generator: ${generator}`);
  // Fleet reads stdout. SkyPilot collects a separate JSON report.
  if (__ENV.APP_IPS && !__ENV.URDR_SUMMARY && complete) {
    lines.push(`URDR_RESULT generator=${generator} checks: ${c.passes} passed, ${c.fails} failed`);
  }
  const summary = `\n${lines.join("\n")}\n\n`;
  if (__ENV.URDR_SUMMARY) {
    const result = { generator, start: __ENV.URDR_START, passed: c.passes, failed: c.fails, complete, summary };
    return { [__ENV.URDR_SUMMARY]: JSON.stringify(result) };
  }
  return { stdout: summary };
}
