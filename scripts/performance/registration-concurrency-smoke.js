// ConferenceProFlow M4.4B2 — small parallel business correctness check (NOT a load baseline).
// Local developer instance only. Two VUs, five iterations each (10 total), one fresh session capacity 6.
// This creates REAL test records and never deletes existing data.
// BASE_URL and SESSION_ID MUST be supplied explicitly to avoid accidental targeting.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const baseUrl = (__ENV.BASE_URL || '').replace(/\/+$/, '');
const sessionId = (__ENV.SESSION_ID || '').trim();
const localUrl = /^http:\/\/(host\.docker\.internal|localhost|127\.0\.0\.1):(\d{2,5})$/.exec(baseUrl);
const validGuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
if (!localUrl || Number(localUrl[2]) > 65535 || !validGuid.test(sessionId)) {
  throw new Error('Provide local BASE_URL (e.g. http://host.docker.internal:5048) and a fresh SESSION_ID GUID. Aborting before POST.');
}

const httpHeaders = { headers: { 'Content-Type': 'application/json' }, timeout: '15s' };
const pollIntervalSeconds = 2;
const finalizationTimeoutMs = 90000;

const acceptanceSuccess = new Rate('cpf_registration_accept_success');
const finalizationSuccess = new Rate('cpf_registration_finalized_within_timeout');
const accepted = new Counter('cpf_registrations_accepted');
const confirmed = new Counter('cpf_registrations_confirmed_observed');
const rejected = new Counter('cpf_registrations_rejected_observed');
const participantErrors = new Counter('cpf_participant_create_errors');
const registrationErrors = new Counter('cpf_registration_create_errors');
const statusErrors = new Counter('cpf_registration_status_errors');
const pendingTimeouts = new Counter('cpf_registration_pending_timeouts');
const registrationPostDuration = new Trend('cpf_registration_post_duration_ms', true);
const finalizationObserved = new Trend('cpf_registration_finalization_observed_ms', true);

export const options = {
  scenarios: {
    registration_parallel_correctness: {
      executor: 'per-vu-iterations',
      vus: 2,
      iterations: 5,
      maxDuration: '12m',
    },
  },
  thresholds: {
    cpf_registration_accept_success: ['rate==1'],
    cpf_registration_finalized_within_timeout: ['rate==1'],
    http_req_failed: ['rate==0'],
    checks: ['rate==1'],
  },
};

function parseJson(response) {
  try { return response.json(); } catch (_) { return null; }
}

function requestPost(path, payload, name) {
  return http.post(`${baseUrl}${path}`, JSON.stringify(payload), {
    ...httpHeaders,
    tags: { name }, // Stable route label, never a dynamic participant or registration ID.
  });
}

export default function () {
  // Synthetic, unique across normal repeat runs. Never use real names or email addresses.
  const unique = `${Date.now()}-${__VU}-${__ITER}-${Math.floor(Math.random() * 1000000000)}`;
  const participantResponse = requestPost(
    '/api/participants',
    { displayName: `Performance Test Participant ${__VU}-${__ITER}`, email: `cpf.m44b2.${unique}@example.com` },
    'POST /api/participants',
  );
  const participant = parseJson(participantResponse);
  const participantOk = check(participantResponse, {
    'participant created (201 and id)': (r) => r.status === 201 && Boolean(participant && validGuid.test(participant.id || '')),
  });
  if (!participantOk) {
    participantErrors.add(1);
    acceptanceSuccess.add(false);
    finalizationSuccess.add(false);
    console.error(`Participant POST failed (HTTP ${participantResponse.status}); iteration ended.`);
    return;
  }

  const startedAtMs = Date.now();
  const registrationResponse = requestPost(
    '/api/registrations',
    { participantId: participant.id, sessionId },
    'POST /api/registrations',
  );
  registrationPostDuration.add(registrationResponse.timings.duration);
  const registration = parseJson(registrationResponse);
  const registrationOk = check(registrationResponse, {
    'registration accepted (201 and id)': (r) => r.status === 201 && Boolean(registration && validGuid.test(registration.id || '')),
  });
  acceptanceSuccess.add(registrationOk);
  if (!registrationOk) {
    registrationErrors.add(1);
    finalizationSuccess.add(false);
    console.error(`Registration POST failed (HTTP ${registrationResponse.status}); iteration ended.`);
    return;
  }
  accepted.add(1);

  // Bound observation time. No repeated POST; GET only until a final business status.
  // This measures client-observed finalization including polling delay and network RTT.
  while (Date.now() - startedAtMs < finalizationTimeoutMs) {
    const response = http.get(`${baseUrl}/api/registrations/${registration.id}`, {
      tags: { name: 'GET /api/registrations/{id}' },
      timeout: '15s',
    });
    const current = parseJson(response);
    const knownStatus = current && ['Pending', 'Confirmed', 'Rejected'].includes(current.status);
    const statusOk = check(response, {
      'registration GET returns known status': (r) => r.status === 200 && Boolean(knownStatus),
    });
    if (!statusOk) {
      statusErrors.add(1);
      finalizationSuccess.add(false);
      console.error(`Registration GET failed (HTTP ${response.status}); iteration ended.`);
      return;
    }

    if (current.status === 'Confirmed' || current.status === 'Rejected') {
      finalizationSuccess.add(true);
      finalizationObserved.add(Date.now() - startedAtMs);
      if (current.status === 'Confirmed') confirmed.add(1);
      else rejected.add(1);
      console.log(`VU ${__VU} / iteration ${__ITER + 1}: final status ${current.status}.`);
      return;
    }
    sleep(pollIntervalSeconds);
  }

  pendingTimeouts.add(1);
  finalizationSuccess.add(false);
  console.error(`VU ${__VU} / iteration ${__ITER + 1}: registration still Pending after bounded observation. Do not retry POST.`);
}
