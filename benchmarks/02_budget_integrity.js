import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const allowedCount = new Counter('budget_allowed_200');
const blockedCount = new Counter('budget_blocked_402');

export const options = {
  scenarios: {
    budget_burst: {
      executor: 'per-vu-iterations',
      vus: Number(__ENV.VUS || 25),
      iterations: Number(__ENV.ITERATIONS || 4),
      maxDuration: '30s',
    },
  },
};

const GATEWAY_URL = __ENV.GATEWAY_URL || 'http://127.0.0.1:8000/v1/chat/completions';
const API_KEY = __ENV.API_KEY || '';

export default function () {
  const headers = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${API_KEY}`,
    'X-Mock-TTFT-Ms': '5',
    'X-Cache': 'bypass',
  };
  const payload = JSON.stringify({
    model: 'mock-fast',
    messages: [{ role: 'user', content: `budget stress ${__VU}-${__ITER}` }],
    max_tokens: 1000,
    stream: false,
  });
  const res = http.post(GATEWAY_URL, payload, { headers });
  if (res.status === 200) {
    allowedCount.add(1);
  } else if (res.status === 402) {
    blockedCount.add(1);
  }
  check(res, {
    'status is 200 or 402': (r) => r.status === 200 || r.status === 402,
  });
}
