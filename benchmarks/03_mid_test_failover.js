import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const servedPrimary = new Counter('served_primary_total');
const servedSecondary = new Counter('served_secondary_total');

export const options = {
  scenarios: {
    steady_traffic: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 10),
      duration: __ENV.DURATION || '18s',
      exec: 'traffic',
    },
    chaos_injector: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: 1,
      exec: 'injectChaos',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.02'],
  },
};

const GATEWAY_URL = __ENV.GATEWAY_URL || 'http://127.0.0.1:8000/v1/chat/completions';
const PRIMARY_ADMIN = __ENV.PRIMARY_ADMIN || 'http://127.0.0.1:9001';
const API_KEY = __ENV.API_KEY || '';

export function traffic() {
  const headers = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${API_KEY}`,
    'X-Mock-TTFT-Ms': '2',
    'X-Cache': 'bypass',
  };
  const payload = JSON.stringify({
    model: 'chaos-chat',
    messages: [{ role: 'user', content: `failover traffic ${__VU}-${__ITER}` }],
    max_tokens: 8,
    stream: false,
  });
  const res = http.post(GATEWAY_URL, payload, { headers });
  const provider = res.headers['X-Gateway-Provider'] || '';
  if (provider === 'mock-primary') {
    servedPrimary.add(1);
  } else if (provider === 'mock-secondary') {
    servedSecondary.add(1);
  }
  check(res, {
    'request succeeded via failover': (r) => r.status === 200,
  });
}

export function injectChaos() {
  sleep(5);
  http.post(
    `${PRIMARY_ADMIN}/internal/chaos`,
    JSON.stringify({ force_status: 429, retry_after: 10 }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  sleep(8);
  http.post(`${PRIMARY_ADMIN}/internal/reset`, null);
}
