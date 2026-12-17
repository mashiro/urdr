import http from "k6/http";
import exec from "k6/execution";
import { check, fail } from "k6";

export const options = {
  scenarios: {
    seed: { executor: "shared-iterations", vus: 48, iterations: 4096, maxDuration: "150s" },
  },
  thresholds: { checks: ["rate==1"], iterations: ["count==4096"] },
};

export default function () {
  const id = exec.scenario.iterationInTest;
  const base = "http://api" + (id % 2) + ":8080/urdrtest.load.v1.LoadService/";
  function write(op, n, fields) {
    const req = { ...fields, commandId: "seed-" + id + "-" + n };
    const res = http.post(base + op, JSON.stringify(req), {
      headers: { "Content-Type": "application/json", "Connect-Protocol-Version": "1" },
    });
    if (!check(res, { [op]: r => r.status === 200 && !!r.json("token") }))
      fail(op + " failed for " + id);
    return res.json();
  }
  const cartId = write("CreateCart", 0, {}).cartId;
  if (!cartId) fail("Missing cart ID");
  const sku = ("seed-" + (id % 256) + "-").padEnd(2048, "x");
  for (let i = 1; i <= 8; i++) write("AddItem", i, { cartId, sku, quantity: 1 });
}
