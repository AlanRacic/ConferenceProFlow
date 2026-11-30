// ConferenceProFlow M4.4D2 — bounded LOCAL controlled-load test (5 registration iterations/second, 60s).
// Each iteration = 1 new synthetic participant + 1 registration; no GET polling or cleanup.
// This is an open workload. Check finalization later via SQL and M4.3 metrics.
// ONLY run with a brand-new session pre-seeded to Capacity=500, ReservedCount=0.
import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const baseUrl = (__ENV.BASE_URL || '').replace(/\/+$/, '');
const sessionId = (__ENV.SESSION_ID || '').trim();
const localHttpUrl = /^http:\/\/(host\.docker\.internal|localhost|127\.0\.0\.1):(\d{2,5})$/.exec(baseUrl);
const guidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
if (!localHttpUrl || Number(localHttpUrl[2]) > 65535 || !guidPattern.test(sessionId)) {
  throw new Error('D2 is LOCAL ONLY. Set BASE_URL=http://host.docker.internal:5048 and NEW SESSION_ID (GUID). Aborting before POST.');
}

const iterationSuccess = new Rate('cpf_m44d2_iteration_success');
const participantsCreated = new Counter('cpf_m44d2_participants_created');
const registrationsAccepted = new Counter('cpf_m44d2_registrations_accepted');
const participantPostErrors = new Counter('cpf_m44d2_participant_post_errors');
const registrationPostErrors = new Counter('cpf_m44d2_registration_post_errors');
const registrationPostDuration = new Trend('cpf_m44d2_registration_post_duration_ms', true);

export const options = {
  scenarios: {
    steady_registration_load_5rps: {
      executor: 'constant-arrival-rate',
      rate: 5,
      timeUnit: '1s',
      duration: '60s',
      preAllocatedVUs: 20,
      maxVUs: 32,
      gracefulStop: '30s',
    },
  },
  thresholds: {
    cpf_m44d2_iteration_success: ['rate==1'],
    checks: ['rate==1'],
    http_req_failed: ['rate==0'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

function tryReadJson(response) {
  try { return response.json(); } catch (_) { return null; }
}

function postJson(path, payload, staticRequestName) {
  return http.post(`${baseUrl}${path}`, JSON.stringify(payload), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '15s',
    tags: { name: staticRequestName },
  });
}

export default function () {
  // Unique for started iterations, even when k6 schedules more than one VU.
  const sequence = exec.scenario.iterationInTest;
  const nonce = `${Date.now()}-${__VU}-${sequence}-${Math.floor(Math.random() * 1000000000)}`;
  const participantResponse = postJson('/api/participants', {
    displayName: `Performance D2 Participant ${sequence}`,
    email: `cpf.m44d2.${nonce}@example.com`,
  }, 'POST /api/participants');

  const participant = tryReadJson(participantResponse);
  const participantOk = check(participantResponse, {
    'D2 participant created with valid ID': (r) => r.status === 201 && Boolean(participant && guidPattern.test(participant.id || '')),
  });
  if (!participantOk) {
    participantPostErrors.add(1);
    iterationSuccess.add(false);
    if (sequence < 10) console.error(`D2 participant POST HTTP ${participantResponse.status} (iteration ${sequence}); registration skipped.`);
    return;
  }
  participantsCreated.add(1);

  const registrationResponse = postJson('/api/registrations', {
    participantId: participant.id,
    sessionId,
  }, 'POST /api/registrations');
  registrationPostDuration.add(registrationResponse.timings.duration);
  const registration = tryReadJson(registrationResponse);
  const registrationOk = check(registrationResponse, {
    'D2 registration accepted with valid ID': (r) => r.status === 201 && Boolean(registration && guidPattern.test(registration.id || '')),
  });
  iterationSuccess.add(registrationOk);
  if (registrationOk) {
    registrationsAccepted.add(1);
  } else {
    registrationPostErrors.add(1);
    if (sequence < 10) console.error(`D2 registration POST HTTP ${registrationResponse.status} (iteration ${sequence}). DO NOT retry on this session.`);
  }
}
