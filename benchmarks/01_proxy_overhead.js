import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: Number(__ENV.VUS || 20),
  duration: __ENV.DURATION || '15s',
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

const TARGET_URL = __ENV.TARGET_URL || 'http://127.0.0.1:8000/v1/chat/completions';
const API_KEY = __ENV.API_KEY || '';
const MODEL = __ENV.MODEL || 'mock-fast';

export default function () {
  const headers = {
    'Content-Type': 'application/json',
    'X-Mock-TTFT-Ms': '0',
    'X-Cache': 'bypass',
  };
  if (API_KEY) {
    headers['Authorization'] = `Bearer ${API_KEY}`;
  }
  const payload = JSON.stringify({
    model: MODEL,
    messages: [{ role: 'user', content: `overhead benchmark ${__VU}-${__ITER}` }],
    max_tokens: 16,
    stream: false,
  });
  const res = http.post(TARGET_URL, payload, { headers });
  check(res, {
    'status is 200': (r) => r.status === 200,
  });
}
