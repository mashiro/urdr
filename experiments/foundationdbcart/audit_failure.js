import cycle, { options as base, handleSummary } from "./arrivals.js";

export default cycle;
export { handleSummary };
export const options = {
  ...base,
  thresholds: { ...base.thresholds, cycle_starts: ["count<0"] },
};
