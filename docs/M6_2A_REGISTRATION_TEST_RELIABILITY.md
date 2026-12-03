# M6.2A — Registration integration-test reliability

**Status:** Source inspection and historical CI investigation complete; proposed test-only corrections pending local build/test and CI.  
**Source baseline:** `14f2d6c78d7ca2726e5f3af816ca560bace1fdbc` (M6.1 merge); the two affected test blobs were also verified against the supplied M5.6 Git archive.  
**Scope:** M6.2 — Test Suite & CI Reliability; Registration failures first.

## 1. Historical evidence

The GitHub Actions run list showed two recent PR runs with successful second attempts, after failed initial attempts. The original failed job logs were retrieved directly, rather than inferring the failing assertion from unrelated warning/error messages.

| Original attempt | Failed test | Actual failure | Disposition |
|---|---|---|---|
| [Run #48, attempt 1](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/46622116079/attempts/1), job 142554301415, 1 Dec 2026 | `RegistrationFinalizationMetricsIntegrationTests.CommittedDecisions_EmitOneCounterAndDurationPerRegistration_NotForDuplicatesOrConflicts` | `Assert.Equal()` expected 4, actual 6 (line 113 in original job) | Isolate process-wide metrics listener from other collections. |
| [Run #40, attempt 1](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/45605848904/attempts/1), job 139176369136, 25 Nov 2026 | `AllocationResultConsumerIntegrationTests.SqlUnavailable_DeliveryIsRedeliveredAfterConsumerRestart` | `System.TimeoutException: Broken-SQL consumer did not receive the message.` (original lines 225/510) | Observe actual processing failure, not a transient queue-state combination. |

Both jobs had successful checkout, restore, Release build and Docker checks; failure occurred in automated tests. Both runs later succeeded on rerun. Run #40 also logged SQL error 4060 (missing database) while the deliberately broken consumer was active. That is consistent with the injected failure and not evidence that the broker failed to deliver the message. Run #48's deliberately injected Kafka acknowledgement/SQL-update failure is not the failing assertion in that run. Do not equate every error log with a failed test.

## 2. First correction: process-wide telemetry isolation

`RegistrationMetrics` uses a static `Meter` and low-cardinality `outcome` tags. The integration test registers a `MeterListener` by meter/instrument name and counts all matching samples in the process. Other Registration integration-test classes invoke the same reconciliation service while xUnit collections can run concurrently. A separate SQL fixture does not isolate a static meter. The excess two samples are consistent with one unrelated finalization; the exact emitting invocation was not traced in the historical log.

Add a dedicated xUnit collection with `DisableParallelization = true` for this listener-based integration test. This serializes only that collection relative to other collections in the same assembly. It does not globally disable CI parallelism, change application telemetry, or add high-cardinality registration identifiers. All existing assertions (exact total four; one count and duration for each outcome; bounded tags; duplicate/conflict behavior) stay unchanged. A passing run supports the correction; it does not prove which call produced the historical extra samples.

## 3. Second correction: observe the injected SQL processing failure

The old test polled `ready == 0 && consumers == 1`. The production `AllocationResultConsumerService` immediately signals its session to restart when reconciliation throws, closes the session without ACK, then waits before reconnecting. A fast error/requeue may occur entirely between polling calls. The old queue-state condition is therefore a transient observation, not reliable evidence of receipt. The historical log shows the injected SQL error while the condition ultimately timed out; the exact interleaving is not reconstructed.

A test-local `ILoggerProvider` now observes the existing delivery-processing error message using a `TaskCompletionSource<Exception>` with asynchronous continuations. It observes only the consumer category and the specific delivery error path, while normal logging remains enabled. The test waits for this signal with the existing 40-second budget and cancellation, and checks SQL error 4060 anywhere in the inner exception chain. If the failure is a different exception (e.g. a network timeout), the test fails rather than treating it as the intended missing-database injection. This is intentionally coupled to the existing log message and SQL error code; if the logging contract changes, update the observer explicitly rather than weakening the test.

After stopping the consumer, the test still requires one ready message and zero consumers, no durable receipt, and now also verifies the Registration remains Pending. It starts a healthy consumer without publishing the message again, waits for receipt, runs the existing queue-drain check, verifies Confirmed status and exactly one Inbox receipt for the registration. Production code, message identity, broker settings, timeouts, EF behavior and database migrations are unchanged.

## 4. Validation gate (pending)

- [ ] Safe local pause of normal Kubernetes workloads, retaining PVCs, per `M5_6_KUBERNETES_RUNBOOK.md` section 4. Docker remains running.
- [ ] Build/test Registration integration project in Release, separately from all other test projects (`-- --parallel none` locally, as in `TESTING_RESOURCE_CONSTRAINED.md`); record actual counts and any failures.
- [ ] Later M6.2 PR: default CI test execution retains all test projects and normal parallelization. Inspect results and original attempts; do not auto-rerun to hide failures.
- [ ] Investigate previously reported Analytics replay/coordinator failure separately. No historical failed CI assertion has yet been established for that scenario by this investigation; do not attribute Registration failures to Kafka.
- [ ] Improve CI diagnostic artifacts if supported by the actual Microsoft.Testing.Platform runner, without changing coverage or retrying failed tests automatically.

One local serial pass is necessary but does not exercise the original parallel contamination window. The standard CI run exercises collection scheduling; even a green CI run is not a statistical guarantee of no future flakes. No new runtime results are asserted here. No .NET SDK or Docker execution was available in the preparation environment; these edits were statically inspected and require validation on the developer machine and CI.
