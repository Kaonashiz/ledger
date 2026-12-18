// Teste de carga: 50 usuários virtuais fazendo POST /transfers por 2 minutos.
// Rodar com scripts/load/run-k6.ps1 (k6 em contêiner, na rede do docker compose).
import http from 'k6/http';
import { check, sleep } from 'k6';

const API = __ENV.API || 'http://api:8080';
const ACCOUNTS = 20;

export const options = {
  scenarios: {
    transfers: { executor: 'constant-vus', vus: 50, duration: '2m' },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:POST /transfers}': ['p(95)<500'],
  },
};

function post(path, body, name) {
  return http.post(`${API}${path}`, JSON.stringify(body), {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `${Date.now()}-${Math.random()}` },
    tags: { name },
  });
}

function waitFor(fn, what) {
  for (let i = 0; i < 150; i++) {
    if (fn()) return;
    sleep(0.2);
  }
  throw new Error(`timeout: ${what}`);
}

export function setup() {
  const ids = [];
  for (let i = 0; i < ACCOUNTS; i++) {
    const id = post('/accounts', {}, 'setup').json('id');
    waitFor(() => http.get(`${API}/accounts/${id}`, { tags: { name: 'setup' } }).status === 200, `conta ${id}`);
    post(`/accounts/${id}/deposits`, { amount: 100000000000 }, 'setup');
    waitFor(() => http.get(`${API}/accounts/${id}`, { tags: { name: 'setup' } }).json('balance') > 0, `deposito ${id}`);
    ids.push(id);
  }
  return { ids };
}

export default function (data) {
  const from = Math.floor(Math.random() * ACCOUNTS);
  const to = (from + 1 + Math.floor(Math.random() * (ACCOUNTS - 1))) % ACCOUNTS;
  const res = post('/transfers', {
    source: data.ids[from], destination: data.ids[to], amount: 1 + Math.floor(Math.random() * 5000),
  }, 'POST /transfers');
  check(res, { '202': (r) => r.status === 202 });
}
