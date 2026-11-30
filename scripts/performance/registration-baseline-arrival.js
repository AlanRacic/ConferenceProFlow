// ConferenceProFlow M4.4C1 — LOCAL, bounded, open-model registration acceptance baseline.
// Each arrival creates one UNIQUE synthetic participant and ONE registration.
// No GET polling in the load-generating iteration: eventual finalization is checked using SQL
// and the M4.3 OpenTelemetry metrics to avoid closed-loop throttling and extra GET load.
// Requires an explicitly supplied fresh SESSION_ID, pre-seeded capacity 100.
// Default offered load: 1 registration iteration/second for 60 seconds (~60 registrations).
// Never point at a public or production endpoint; no cleanup/destructive operations.
import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const baseUrl = (__ENV.BASE_URL || '').replace(/\/+$/, '');
const sessionId = (__ENV.SESSION_ID || '').trim();
const urlMatch = /^http:\/\/(host\.docker\.internal|localhost|127\.0\.0\.1):(\d{2,5})$/.exec(baseUrl);
const guidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
if (!urlMatch || Number(urlMatch[2]) > 65535 || !guidPattern.test(sessionId)) {
  throw new Error('Provide local HTTP BASE_URL (e.g. http://host.docker.internal:5048) and a NEW SESSION_ID GUID. Aborting before POST.');
}

const iterationSuccess = new Rate('cpf_baseline_iteration_success');
const participantsCreated = new Counter('cpf_baseline_participants_created');
const registrationsAccepted = new Counter('cpf_baseline_registrations_accepted');
const participantPostErrors = new Counter('cpf_baseline_participant_post_errors');
const registrationPostErrors = new Counter('cpf_baseline_registration_post_errors');
const registrationPostDuration = new Trend('cpf_baseline_registration_post_duration_ms', true);

export const options = {
  scenarios: {
    steady_acceptance_baseline: {
      executor: 'constant-arrival-rate',
      rate: 1,
      timeUnit: '1s',
      duration: '60s',
      preAllocatedVUs: 8,
      maxVUs: 12,
      gracefulStop: '20s',
    },
  },
  // Correctness gates only. NO arbitrary latency/SLO thresholds before measuring baseline.
  thresholds: {
    cpf_baseline_iteration_success: ['rate==1'],
    http_req_failed: ['rate==0'],
    checks: ['rate==1'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

function tryParseJson(response) {
  try { return response.json(); } catch (_) { return null; }
}

function postJson(path, payload, staticLabel) {
  return http.post(`${baseUrl}${path}`, JSON.stringify(payload), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '15s',
    tags: { name: staticLabel },
  });
}

export default function () {
  // iterationInTest is unique for this scenario even when VUs are dynamically scheduled.
  const seq = exec.scenario.iterationInTest;
  const nonce = `${Date.now()}-${__VU}-${seq}-${Math.floor(Math.random() * 1000000000)}`;
  const participantResponse = postJson('/api/participants', {
    displayName: `Performance Baseline ${seq}`,
    email: `cpf.m44c1.${nonce}@example.com`,
  }, 'POST /api/participants');
  const participant = tryParseJson(participantResponse);
  const participantOk = check(participantResponse, {
    'participant created with valid ID': (r) => r.status === 201 && Boolean(participant && guidPattern.test(participant.id || '')),
  });
  if (!participantOk) {
    participantPostErrors.add(1);
    iterationSuccess.add(false);
    console.error(`Participant POST failed (HTTP ${participantResponse.status}); iteration ${seq}. No registration POST attempted.`);
    return;
  }
  participantsCreated.add(1);

  const registrationResponse = postJson('/api/registrations', {
    participantId: participant.id,
    sessionId,
  }, 'POST /api/registrations');
  registrationPostDuration.add(registrationResponse.timings.duration);
  const registration = tryParseJson(registrationResponse);
  const registrationOk = check(registrationResponse, {
    'registration accepted with valid ID': (r) => r.status === 201 && Boolean(registration && guidPattern.test(registration.id || '')),
  });
  iterationSuccess.add(registrationOk);
  if (registrationOk) {
    registrationsAccepted.add(1);
  } else {
    registrationPostErrors.add(1);
    console.error(`Registration POST failed (HTTP ${registrationResponse.status}); iteration ${seq}. Do not retry on the same session.`);
  }
}
