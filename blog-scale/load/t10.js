// k6 load test of the T10 workload (runs INSIDE the cluster as a Job: no Windows port forwarding in the numbers).
//
// Open model, like the SIS #3 generator: requests are STARTED at a fixed rate (arrival-rate executors), whether or
// not earlier ones have finished. A slow server therefore shows up as high latency (and "dropped_iterations" if k6
// runs out of VUs), not as a politely lower request rate (coordinated omission).
//
// MODE=steady : READ_RPS reads/s + WRITE_RPS writes/s for DURATION
// MODE=ramp   : reads LOW -> MID -> PEAK -> LOW /s in stages (watch the HPA react), writes constant
//
// Ids come from the seed formulas (blog-db/sql/02_seed.sql), so no setup queries are needed.
import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

// answers that are not success, by kind (503 = shed by bulkhead / breaker open / DB down, 429 = rate limited)
const resp503 = new Counter('resp_503');
const resp429 = new Counter('resp_429');
const respOtherErr = new Counter('resp_other_error');   // 0 = timeout / connection error, 4xx, 500
function count(res) {
  if (res.status === 503) resp503.add(1);
  else if (res.status === 429) resp429.add(1);
  else if (res.status === 0 || res.status >= 400) respOtherErr.add(1);
}

const BASE = __ENV.BASE || 'http://blog-api.blog.svc.cluster.local:18081';
const MODE = __ENV.MODE || 'steady';
const READ_RPS = Number(__ENV.READ_RPS || 4000);
const WRITE_RPS = Number(__ENV.WRITE_RPS || 200);
const DURATION = __ENV.DURATION || '3m';
const HOT = Number(__ENV.HOT_SHARE || 0.8);   // share of requests that go to the popular part of the data

const EPOCH_MS = 1704067200000, POSTS = 5000000, USERS = 200000, HOT_POSTS = 1000;
const postId = (i) => String((EPOCH_MS + i * 10000) * 4096);       // < 2^53: exact in JavaScript
const rnd = (n) => 1 + Math.floor(Math.random() * n);              // 1..n
const hotPostNo = () => POSTS - Math.floor(Math.random() * HOT_POSTS);
const anyPostNo = () => (Math.random() < HOT ? hotPostNo() : rnd(POSTS));
const anyAuthor = () => (Math.random() < HOT ? rnd(1000) : rnd(USERS));

// MODE=steps : capacity test -- reads 500, 1000, 1500, 2000, 3000, 4000 /s for STEP each (finds the knee)
const STEP = __ENV.STEP || '60s';
const stepsScenario = {
  executor: 'ramping-arrival-rate', exec: 'read', startRate: 500, timeUnit: '1s',
  preAllocatedVUs: 200, maxVUs: 1500,
  stages: [500, 1000, 1500, 2000, 3000, 4000].flatMap((r) => [{ target: r, duration: '5s' }, { target: r, duration: STEP }]),
};

const LOW = Number(__ENV.LOW || 300), MID = Number(__ENV.MID || 1200), PEAK = Number(__ENV.PEAK || 2000);

const readScenario = MODE === 'steps' ? stepsScenario : MODE === 'ramp'
  ? {
      // LOW -> MID -> PEAK -> LOW reads/s. Defaults sized to the measured capacity of this 8-vCPU machine (~1.6k req/s,
      // see capacity4), so the HPA has something to react to without the whole node collapsing.
      executor: 'ramping-arrival-rate', exec: 'read', startRate: LOW, timeUnit: '1s',
      preAllocatedVUs: 200, maxVUs: 1500,
      stages: [
        { target: LOW, duration: '1m' },
        { target: MID, duration: '2m' },
        { target: MID, duration: '4m' },
        { target: PEAK, duration: '1m' },
        { target: PEAK, duration: '3m' },
        { target: LOW, duration: '1m' },
        { target: LOW, duration: '3m' },
      ],
    }
  : {
      executor: 'constant-arrival-rate', exec: 'read', rate: READ_RPS, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 200, maxVUs: 1500,
    };

const stepSec = parseInt(STEP, 10);
const writeDuration = MODE === 'ramp' ? '15m' : MODE === 'steps' ? `${6 * (stepSec + 5)}s` : DURATION;

const OPS = ['get_post', 'feed', 'comments', 'replies', 'create_post', 'add_comment'];
const thresholds = {
  'http_req_duration{kind:read}': ['p(99)<120'],
  'http_req_duration{kind:write}': ['p(99)<120'],
  'http_req_failed': ['rate<0.01'],
};
for (const op of OPS) {                                  // thresholds make per-op stats appear in the summary
  thresholds[`http_req_duration{op:${op}}`] = ['p(99)<120'];
  thresholds[`http_req_failed{op:${op}}`] = ['rate<0.01'];
}

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max', 'count'],
  scenarios: {
    reads: readScenario,
    writes: {
      executor: 'constant-arrival-rate', exec: 'write', rate: WRITE_RPS, timeUnit: '1s', duration: writeDuration,
      preAllocatedVUs: 50, maxVUs: 300,
    },
  },
  thresholds,
};

const tags = (op, kind) => ({ tags: { op, kind } });

// GetPost 35 % / Feed 30 % / Comments 30 % / Replies 5 %  (the SIS #3 read mix)
export function read() {
  const r = Math.random();
  let res;
  if (r < 0.35)      res = http.get(`${BASE}/v1/posts/${postId(anyPostNo())}`, tags('get_post', 'read'));
  else if (r < 0.65) res = http.get(`${BASE}/v1/authors/${anyAuthor()}/posts?limit=20`, tags('feed', 'read'));
  else if (r < 0.95) res = http.get(`${BASE}/v1/posts/${postId(anyPostNo())}/comments?limit=20`, tags('comments', 'read'));
  else               res = http.get(`${BASE}/v1/comments/${rnd(400000)}/replies?limit=20`, tags('replies', 'read'));
  count(res);
  check(res, { 'read 200': (x) => x.status === 200 });
}

const JSON_HDR = { 'Content-Type': 'application/json' };

// CreatePost 30 % / AddComment 70 % (20 % of comments are replies); 5 % of writes are sent twice with the same
// Idempotency-Key (a client retry): the second answer must be 200 "replayed", not a second row.
export function write() {
  const key = `${exec.vu.idInTest}-${exec.scenario.iterationInTest}-${Date.now()}`;
  let url, body, op;
  if (Math.random() < 0.3) {
    op = 'create_post';
    url = `${BASE}/v1/posts`;
    body = JSON.stringify({ authorId: rnd(USERS), title: `load ${key}`, body: 'x'.repeat(512) });
  } else {
    op = 'add_comment';
    let post = Math.random() < HOT ? hotPostNo() : rnd(POSTS);
    let parentId = null;
    if (Math.random() < 0.2) {                       // a reply to top-level comment t (t <= 2M lives on hot post)
      const t = rnd(2000000);
      parentId = t;
      post = POSTS - ((t - 1) % HOT_POSTS);
    }
    url = `${BASE}/v1/posts/${postId(post)}/comments`;
    body = JSON.stringify({ userId: rnd(USERS), text: `comment ${key}`, parentId });
  }
  const params = { headers: Object.assign({ 'Idempotency-Key': key }, JSON_HDR), tags: { op, kind: 'write' } };
  const res = http.post(url, body, params);
  count(res);
  check(res, { 'write 201': (x) => x.status === 201 });
  if (Math.random() < 0.05) {
    const again = http.post(url, body, params);
    check(again, { 'retry replayed 200': (x) => x.status === 200 });
  }
}

// Machine-readable result for results/*.json (parsed by report.py)
export function handleSummary(data) {
  return { stdout: '\n=====K6_SUMMARY_JSON=====\n' + JSON.stringify(data) + '\n=====END=====\n' };
}
