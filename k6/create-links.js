// Benchmark: POST /links — auth + SSRF validation + INSERT, through the
// token-bucket rate limiter (run the server with KITE_RATE_CAPACITY large
// enough for the target rate, or expect 429s and read them honestly).
//
//   RATE=500 BASE=http://127.0.0.1:8080 API_KEY=... k6 run k6/create-links.js
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE || 'http://127.0.0.1:8080';
const RATE = parseInt(__ENV.RATE || '500', 10);
const DURATION = __ENV.DURATION || '30s';
const KEY = __ENV.API_KEY || '';
const P99 = __ENV.P99_MS || '30';

export const options = {
  scenarios: {
    create: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.min(1000, Math.ceil(RATE / 10)),
      maxVUs: Math.ceil(RATE / 2),
    },
  },
  thresholds: {
    http_req_duration: [`p(99)<${P99}`],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

let seq = 0;
let vu = __VU;

export default function () {
  seq += 1;
  const res = http.post(
    `${BASE}/links`,
    JSON.stringify({ target: `https://example.com/bench/${vu}/${seq}` }),
    {
      headers: { 'x-api-key': KEY, 'content-type': 'application/json' },
      redirects: 0,
    },
  );
  check(res, { '201 created': (r) => r.status === 201 });
}
