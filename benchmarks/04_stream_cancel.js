import http from 'k6/http';
import { Counter } from 'k6/metrics';

const abortedClients = new Counter('aborted_client_streams');

export const options = {
  scenarios: {
    short_lived_streams: {
      executor: 'per-vu-iterations',
      vus: Number(__ENV.VUS || 10),
      iterations: Number(__ENV.ITERATIONS || 3),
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
    'X-Mock-Chunk-Delay-Ms': '25',
  };
  const payload = JSON.stringify({
    model: 'mock-fast',
    messages: [{ role: 'user', content: `cancel stream ${__VU}-${__ITER}` }],
    max_tokens: 200,
    stream: true,
  });
  const res = http.post(GATEWAY_URL, payload, { headers, timeout: '300ms' });
  if (res.status === 0) {
    abortedClients.add(1);
  }
}
