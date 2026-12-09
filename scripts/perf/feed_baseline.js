import http from "k6/http";
import { check, sleep } from "k6";
import { Rate } from "k6/metrics";

const baseURL = (__ENV.BASE_URL || "http://host.docker.internal:8080").replace(/\/$/, "");
const scene = __ENV.SCENE || "timeline";
const limit = Number(__ENV.LIMIT || 10);
const thinkTime = Number(__ENV.THINK_TIME || 0);
const vus = Number(__ENV.VUS || 10);
const iterations = Number(__ENV.ITERATIONS || 0);
const duration = __ENV.DURATION || "20s";
const successRate = new Rate("feed_success_rate");

const execution = iterations > 0
  ? { vus, iterations }
  : { vus, duration };

export const options = {
  ...execution,
  summaryTrendStats: ["min", "med", "avg", "p(90)", "p(95)", "p(99)", "max"],
};

export function setup() {
  if (scene !== "following") {
    return {};
  }
  const account = __ENV.PERF_ACCOUNT || "";
  const password = __ENV.PERF_PASSWORD || "";
  if (!account || !password) {
    throw new Error("following benchmark requires PERF_ACCOUNT and PERF_PASSWORD");
  }
  const response = http.post(
    `${baseURL}/api/sessions`,
    JSON.stringify({ account, password }),
    { headers: { "Content-Type": "application/json" } },
  );
  if (response.status !== 200) {
    throw new Error(`following benchmark login failed: ${response.status}`);
  }
  return { token: response.json("access_token") };
}

export default function (data) {
  const headers = data.token ? { Authorization: `Bearer ${data.token}` } : {};
  const response = http.get(
    `${baseURL}/api/feed-items?scene=${encodeURIComponent(scene)}&limit=${limit}`,
    { headers },
  );
  const ok = check(response, {
    "status is 200": (res) => res.status === 200,
    "contains items array": (res) => Array.isArray(res.json("items")),
  });
  successRate.add(ok);
  sleep(thinkTime);
}
