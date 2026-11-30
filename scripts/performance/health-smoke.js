// M4.4A — connection smoke check, NOT a performance benchmark.
// Calls only GET /health; never creates or modifies business data.
// Docker Desktop on Windows: BASE_URL=http://host.docker.internal:5048
// Native k6 on Windows:     BASE_URL=http://127.0.0.1:5048
import http from 'k6/http';
import { check, sleep } from 'k6';

const baseUrl = (__ENV.BASE_URL || 'http://host.docker.internal:5048').replace(/\/+$/, '');

export const options = {
  scenarios: {
    health_connectivity: {
      executor: 'shared-iterations',
      vus: 1,
      iterations: 3,
      maxDuration: '30s',
    },
  },
  thresholds: {
    checks: ['rate==1'],
    http_req_failed: ['rate==0'],
  },
};

export default function () {
  const response = http.get(`${baseUrl}/health`, {
    tags: { name: 'GET /health' },
    timeout: '10s',
  });

  check(response, {
    'GET /health returns HTTP 200': (r) => r.status === 200,
    'GET /health returns Healthy': (r) => String(r.body).trim() === 'Healthy',
  });

  sleep(1);
}
