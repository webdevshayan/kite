// Benchmark: GET /{code} with a warm Redis cache.
//
//   RATE=5000 DURATION=30s BASE=http://127.0.0.1:8080 API_KEY=... CODE=bmhit0 k6 run k6/redirect-hit.js
//
// Threshold defaults mirror the published targets (p99<10ms at 10k rps on
// adequate hardware); override with P99_MS/P50_MS and always read the raw
// summary — constrained hardware reports real numbers, not projections.
import http from 'k6/http';
import { sleep } from 'k6';

const BASE = __ENV.BASE || 'http://127.0.0.1:8080';
const RATE = parseInt(__ENV.RATE || '5000', 10);
const DURATION = __ENV.DURATION || '30s';
const CODE = __ENV.CODE || 'bmhit0';
const P99 = __ENV.P99_MS || '10';
const P50 = __ENV.P50_MS || '1';

export const options = {
  scenarios: {
    redirect_hit: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.min(2000, Math.ceil(RATE / 25)),
      maxVUs: Math.ceil(RATE / 5),
    },
  },
  thresholds: {
    http_req_duration: [`p(99)<${P99}`, `p(50)<${P50}`],
    http_req_failed: ['rate==0'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

export default function () {
  const res = http.get(`${BASE}/${CODE}`, { redirects: 0 });
  if (res.status !== 302) {
    // A non-302 is a failure of the benchmark premise, not of load.
    sleep(0.01);
  }
}
