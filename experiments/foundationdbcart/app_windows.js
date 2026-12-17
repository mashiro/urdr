// Keep the original VU function, scenarios, checks and percentile table.
import cart, { options as original, handleSummary as summarize } from "./cart.js";

export default cart;

const fields = ["duration", "blocked", "connecting", "tls_handshaking", "sending", "waiting", "receiving"];
const thresholds = { ...original.thresholds };
const tags = Object.keys(thresholds)
  .filter((key) => key.startsWith("http_req_duration{"))
  .map((key) => key.slice("http_req_duration".length));
for (const tag of tags) {
  for (const field of fields) thresholds[`http_req_${field}${tag}`] = [];
}

export const options = {
  ...original,
  thresholds,
  summaryTrendStats: [...original.summaryTrendStats, "avg"],
};

export function handleSummary(data) {
  const result = summarize(data);
  const pair = (key) => {
    const { count, avg } = data.metrics[key].values;
    return [count, avg];
  };
  const stats = { iteration: pair("iteration_duration") };
  for (const tag of tags) {
    const op = tag.match(/,op:(\w+)}/)[1];
    if (stats[op]) throw new Error("Run one VU level per stage");
    stats[op] = {};
    for (const field of fields) stats[op][field] = pair(`http_req_${field}${tag}`);
  }
  result.stdout += `http ${JSON.stringify(stats)}\n`;
  return result;
}
