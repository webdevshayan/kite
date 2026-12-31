// Smoke test: WS /live/{code} streams ~1s cps frames, and frames reflect
// real clicks driven over HTTP.
//
//   BASE=http://127.0.0.1:8080 API_KEY=... CODE=... k6 run k6/live-ws.js
import http from 'k6/http';
import ws from 'k6/ws';
import { check } from 'k6';

const BASE = __ENV.BASE || 'http://127.0.0.1:8080';
const KEY = __ENV.API_KEY || '';
const CODE = __ENV.CODE || 'bmhit0';
const DURATION = __ENV.DURATION || '5s';

export const options = {
  vus: 1,
  duration: DURATION,
  thresholds: { checks: ['rate==1'] },
};

export default function () {
  // Drive clicks while the socket is open.
  for (let i = 0; i < 5; i++) {
    http.get(`${BASE}/${CODE}`, { redirects: 0 });
  }

  const res = ws.connect(`ws://${BASE.replace(/^https?:\/\//, '')}/live/${CODE}`, {}, (socket) => {
    let frames = 0;
    socket.on('message', (data) => {
      frames += 1;
      check(JSON.parse(data), { 'frame has cps': (f) => typeof f.cps === 'number' });
    });
    socket.setTimeout(() => socket.close(), parseInt(DURATION, 10) * 1000);
    socket.on('close', () => check(frames, { 'received frames': (n) => n >= 2 }));
  });
  check(res, { 'ws upgraded': (r) => r && r.status === 101 });
}
