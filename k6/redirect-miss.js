// Benchmark: GET /{code} with a COLD cache — every request resolves a code
// that was never requested, exercising the Postgres read path (SELECT + cache
// write-back) instead of Redis. Seed first:
//   kite bench-seed 200000 bmm   &&  RATE=2000 CODE_PREFIX=bmm CODE_SPACE=200000 k6 run k6/redirect-miss.js
import http from 'k6/http';

const BASE = __ENV.BASE || 'http://127.0.0.1:8080';
const RATE = parseInt(__ENV.RATE || '2000', 10);
const DURATION = __ENV.DURATION || '30s';
const PREFIX = __ENV.CODE_PREFIX || 'bmm';
const SPACE = parseInt(__ENV.CODE_SPACE || '200000', 10);
const P99 = __ENV.P99_MS || '25';

export const options = {
  scenarios: {
    redirect_miss: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.min(2000, Math.ceil(RATE / 25)),
      maxVUs: Math.ceil(RATE / 5),
    },
  },
  thresholds: {
    http_req_duration: [`p(99)<${P99}`],
    http_req_failed: ['rate==0'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

export default function () {
  // Uniform over the seeded space: each code is seen ~once → true miss.
  const code = PREFIX + Math.floor(Math.random() * SPACE);
  http.get(`${BASE}/${code}`, { redirects: 0 });
}
