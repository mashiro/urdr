// Reuse cart.js through the existing HTTP timing wrapper.
import cart, { options as base, handleSummary as summarize } from "./app_windows.js";
import exec from "k6/execution";
import { Counter, Trend } from "k6/metrics";

const rate = Number(__ENV.RATE);
const vus = Number(__ENV.VUS);
const name = `vus_${vus}`;
const starts = new Counter("cycle_starts");
const completed = new Counter("cycle_completions");
const used = new Counter("used_vus");
const first = new Trend("first_start_ms");
const lag = new Trend("start_lag_ms");
const target = rate * parseInt(__ENV.DURATION, 10);
export const options = {
  ...base,
  scenarios: {
    [name]: {
      executor: "constant-arrival-rate",
      preAllocatedVUs: vus,
      maxVUs: vus,
      rate,
      timeUnit: "1s",
      // Let the last scheduled slot start despite timer jitter. Extra
      // executor ticks are counted separately and never touch the cart.
      duration: `${parseInt(__ENV.DURATION, 10) * 1000 + 25}ms`,
      gracefulStop: "5s",
    },
  },
  thresholds: {
    ...base.thresholds,
    dropped_iterations: ["count==0"],
    cycle_starts: [`count==${target}`],
    cycle_completions: [`count==${target}`],
    start_lag_ms: ["p(99)<=20"],
  },
  summaryTrendStats: [...base.summaryTrendStats, "max"],
};

export default function () {
  const elapsed = Date.now() - exec.scenario.startTime;
  const slot = exec.scenario.iterationInTest;
  if (slot >= target) return;
  if (__ITER === 0) used.add(1);
  if (slot === 0) first.add(elapsed);
  starts.add(1);
  lag.add(Math.max(0, elapsed - slot * 1000 / rate));
  cart();
  completed.add(1);
}

export function handleSummary(data) {
  const result = summarize(data);
  const m = data.metrics;
  const timing = m.start_lag_ms.values;
  const stats = {
    target, rate, vus,
    used: m.used_vus.values.count,
    starts: m.cycle_starts.values.count,
    completed: m.cycle_completions.values.count,
    executor: m.iterations.values.count,
    drops: m.dropped_iterations?.values.count ?? 0,
    first: m.first_start_ms.values.avg,
    lag95: timing["p(95)"],
    lag99: timing["p(99)"],
    worst: timing.max,
    elapsed: data.state.testRunDurationMs,
  };
  result.stdout += `arrival ${JSON.stringify(stats)}\n`;
  return result;
}
