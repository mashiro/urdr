import cycle, { options as base } from "./arrivals.js";
import exec from "k6/execution";

const periods = ["pre", "middle", "late"];
const thresholds = { ...base.thresholds };
const keys = [];
for (const phase of periods) {
  for (const metric of ["cycle_starts", "cycle_completions", "start_lag_ms", "checks",
                         "http_req_failed", "http_req_duration,op:AddItem", "checks,check:AddItem",
                         "checks,check:CreateCart"]) {
    const [name, tag] = metric.split(",");
    const key = name + "{phase:" + phase + (tag ? "," + tag : "") + "}";
    thresholds[key] = [];
    keys.push(key);
  }
}
export const options = { ...base, thresholds };

export default function () {
  const slot = exec.scenario.iterationInTest;
  if (!slot) console.log("epoch=" + exec.scenario.startTime);
  const t = slot / Number(__ENV.RATE);
  exec.vu.metrics.tags.phase = periods[t < Number(__ENV.INTERVENTION) ? 0 : t < Number(__ENV.LATE) ? 1 : 2];
  cycle();
}

export function handleSummary({ metrics }) {
  const result = {};
  for (const key of [...keys, "dropped_iterations", "start_lag_ms"])
    result[key] = metrics[key]?.values;
  return { stdout: "summary " + JSON.stringify(result) + "\n" };
}
