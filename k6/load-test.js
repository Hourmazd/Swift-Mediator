import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend, Counter, Rate } from 'k6/metrics';

// ── Configuration ─────────────────────────────────────────────────────────────

const BASE_URL         = __ENV.BASE_URL         || 'http://localhost:5000';
const TARGET_RPS       = parseInt(__ENV.TARGET_RPS       || '1000');
const WARMUP_DURATION  = __ENV.WARMUP_DURATION  || '30s';
const SUSTAIN_DURATION = __ENV.SUSTAIN_DURATION || '30s';

// ── Custom metrics ─────────────────────────────────────────────────────────────

// Mediator-only overhead extracted from X-Processing-Time-Ms response header.
// Excludes k6 network stack and OS TCP overhead — the closest measure to N2.
const mediatorOverheadMs = new Trend('mediator_processing_ms', true);
const errorCount         = new Counter('mediator_errors');
const checkFailRate      = new Rate('mediator_check_failures');

// ── Load profile ───────────────────────────────────────────────────────────────

const preAllocatedVUs = Math.min(Math.ceil(TARGET_RPS / 5), 500);
const maxVUs          = Math.min(TARGET_RPS * 2, 2000);

export const options = {
  scenarios: {
    load: {
      executor: 'ramping-arrival-rate',
      startRate: 0,
      timeUnit: '1s',
      preAllocatedVUs: preAllocatedVUs,
      maxVUs: maxVUs,
      stages: [
        { target: TARGET_RPS, duration: WARMUP_DURATION  },
        { target: TARGET_RPS, duration: SUSTAIN_DURATION },
        { target: 0,          duration: '10s'             },
      ],
    },
  },
  // No thresholds — observe only. Add threshold entries here to gate CI.
};

// ── Helpers ────────────────────────────────────────────────────────────────────

function uuidv4() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
    const r = Math.random() * 16 | 0;
    return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
  });
}

function buildMtPayload(uetr) {
  return `{3:{121:${uetr}}}{4:\n:20:PERFTEST\n:32A:260101USD10000,00\n-}`;
}

function buildRequestBody(uetr) {
  return JSON.stringify({
    uetr:    uetr,
    payload: buildMtPayload(uetr),
    format:  0,
  });
}

const HEADERS = { 'Content-Type': 'application/json' };

// ── Smoke check ────────────────────────────────────────────────────────────────
// Runs once before the load stages. Aborts the test if the service is unreachable
// or returns an unexpected status, rather than flooding with failing requests.

export function setup() {
  const uetr = uuidv4();
  const res  = http.post(`${BASE_URL}/v1/messages`, buildRequestBody(uetr), { headers: HEADERS });

  if (res.status !== 200) {
    throw new Error(
      `Smoke check failed — expected 200, got ${res.status}. ` +
      `Body: ${res.body}. ` +
      `Ensure the service is running at ${BASE_URL}.`
    );
  }

  console.log(`Smoke check passed (${res.timings.duration.toFixed(1)} ms). Starting load.`);
  console.log(`Profile: ${TARGET_RPS} RPS | warmup ${WARMUP_DURATION} | sustain ${SUSTAIN_DURATION}`);
}

// ── Main VU function ───────────────────────────────────────────────────────────

export default function () {
  const uetr = uuidv4();
  const res  = http.post(`${BASE_URL}/v1/messages`, buildRequestBody(uetr), { headers: HEADERS });

  // Record mediator-only processing time from response header.
  const processingHeader = res.headers['X-Processing-Time-Ms'];
  if (processingHeader) {
    mediatorOverheadMs.add(parseFloat(processingHeader));
  }

  const passed = check(res, {
    'status is 200':                   r => r.status === 200,
    'X-Correlation-UETR header set':   r => r.headers['X-Correlation-UETR'] !== undefined,
    'X-Processing-Time-Ms header set': r => r.headers['X-Processing-Time-Ms'] !== undefined,
    'response uetr matches':           r => {
      try { return JSON.parse(r.body).uetr === uetr; } catch { return false; }
    },
  });

  if (!passed) {
    checkFailRate.add(1);
  } else {
    checkFailRate.add(0);
  }

  if (res.status !== 200) {
    errorCount.add(1);
  }
}

// ── Custom summary ─────────────────────────────────────────────────────────────

export function handleSummary(data) {
  const metrics  = data.metrics;
  const dur      = metrics.http_req_duration;
  const overhead = metrics.mediator_processing_ms;
  const reqs     = metrics.http_reqs;
  const failed   = metrics.http_req_failed;
  const checks   = metrics.checks;

  const p = (m, pct) => m && m.values[`p(${pct})`] != null
    ? m.values[`p(${pct})`].toFixed(2)
    : 'n/a';

  const pct = (v) => v != null ? (v * 100).toFixed(3) + '%' : 'n/a';

  const totalReqs    = reqs    ? reqs.values.count              : 0;
  const avgRps       = reqs    ? reqs.values.rate.toFixed(1)    : 'n/a';
  const failRate     = failed  ? pct(failed.values.rate)        : 'n/a';
  const failCount    = failed  ? Math.round(failed.values.passes || 0) : 0;
  const checksPassed = checks  ? checks.values.passes           : 0;
  const checksFailed = checks  ? checks.values.fails            : 0;

  const lines = [
    '',
    '── Load profile ─────────────────────────────────────────────────',
    `  Target RPS        : ${TARGET_RPS}`,
    `  Warmup            : ${WARMUP_DURATION}  |  Sustain : ${SUSTAIN_DURATION}`,
    `  URL               : ${BASE_URL}`,
    '',
    '── Throughput ───────────────────────────────────────────────────',
    `  Requests sent     : ${totalReqs.toLocaleString()}`,
    `  RPS (avg)         : ${avgRps}`,
    '',
    '── Latency — end-to-end HTTP (http_req_duration) ────────────────',
    `  p50               : ${p(dur, 50)} ms`,
    `  p95               : ${p(dur, 95)} ms`,
    `  p99               : ${p(dur, 99)} ms`,
    `  max               : ${dur ? dur.values.max.toFixed(2) : 'n/a'} ms`,
    '',
    '── Latency — mediator overhead (X-Processing-Time-Ms) ───────────',
    `  p50               : ${p(overhead, 50)} ms`,
    `  p95               : ${p(overhead, 95)} ms`,
    `  p99               : ${p(overhead, 99)} ms`,
    `  max               : ${overhead ? overhead.values.max.toFixed(2) : 'n/a'} ms`,
    '',
    `  NFR N2 target     : p99 < 5 ms   →  ${
      overhead && overhead.values['p(99)'] != null
        ? overhead.values['p(99)'] < 5 ? '✓ PASS' : '✗ FAIL'
        : 'n/a (header not received)'
    }`,
    '',
    '── Errors ───────────────────────────────────────────────────────',
    `  Failed requests   : ${failCount.toLocaleString()}  (${failRate})`,
    `  Check failures    : ${checksFailed.toLocaleString()}`,
    `  Check passes      : ${checksPassed.toLocaleString()}`,
    '',
    `  NFR N1 target     : avg RPS ≥ ${TARGET_RPS}   →  ${
      reqs && reqs.values.rate >= TARGET_RPS ? '✓ PASS' : '✗ MISS'
    }`,
    '─────────────────────────────────────────────────────────────────',
    '',
  ];

  const summary = lines.join('\n');
  console.log(summary);

  // Return empty object to suppress k6's default summary output.
  // Remove the return to see both summaries side-by-side.
  return {};
}
