# M6.2B — Kafka replay test reliability

**Related work:** Issue #67, M6.2 — Test Suite & CI Reliability  
**Source baseline:** `14f2d6c78d7ca2726e5f3af816ca560bace1fdbc` (M6.1 merge). The replay test, Analytics metrics test and existing serial collection definition in the supplied Git archive were verified against the current baseline's Git blob hashes. M6.2A local Registration regression was reported successful by the developer; the combined changes have not yet been validated in CI.  
**Status:** Proposed test-only correction, pending local Analytics regression and normal CI.

## 1. Evidence and limits

The developer previously reported an intermittent failure of `MissingRetainedRecord_ResumeRefusesToDeclareCompleteOrSkipTheGap` and a `Broker: Not coordinator` message, followed by a successful rerun. The full failing local stack trace is not available in this review. Neither the precise failing Kafka operation nor the cause of the reported failure is established. The two recovered historical CI failures (runs #40 and #48) were actually Registration integration-test failures; see `M6_2A_REGISTRATION_TEST_RELIABILITY.md`. They are not evidence of an Analytics coordinator failure.

The current CI baseline is [PR #66 run #60](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/47085370106), job 144179880635: 78 Analytics tests passed and 412 tests passed in total, before the M6.2 changes. This successful run establishes the expected count, not the absence of intermittent failures.

## 2. Source review

- `tests/ConferenceProFlow.Analytics.IntegrationTests/Replay/KafkaReplayRunnerIntegrationTests.cs`: one disposable Kafka and SQL Server container per fixture; unique test topics and groups; each case resets only the disposable replay DB and cleans up its own manifest. Container startup does not explicitly exercise the coordinator for each test group. The original `ReadGroupOffset` called `Committed` once, with a ten-second timeout. The retention-gap case reads the offset both before and after the refused resume.
- `src/ConferenceProFlow.Analytics.Worker/Replay/KafkaAnalyticsReplayRunner.cs`: application preflight and resume read committed offsets; SQL processing precedes offset commit. The runner must fail rather than skip a missing required record. These application operations are **not** retried or modified in this work item.
- `tests/ConferenceProFlow.Analytics.IntegrationTests/Messaging/KafkaAnalyticsRecordHandlerIntegrationTests.cs`: `AnalyticsM34ESerial` already declares `DisableParallelization = true`. Both the replay and durable consumer classes use it. The durable consumer emits process-wide metrics, so its existing non-parallel collection already prevents simultaneous execution with the separate `AnalyticsKafkaConsumerMetricsTests` listener class. The preview consumer does not emit those live metrics. No further metrics collection change is required on the reviewed baseline.

## 3. Targeted change: read-only coordinator readiness and observation

Replace the replay test's offset reader with `ReadGroupOffsetAsync`:

- Before a fresh replay, ask Kafka for the committed offset of the **actual test group** on the first partition of the created topic. This exercises the group coordinator rather than relying solely on container startup. It does not assert that every fresh run has an unused group: the existing reuse-rejection case deliberately uses a previously committed group and must still exercise the production guard.
- Before deliberately committing the separate live test group's offset, assert its initial offset is unset. No probe itself consumes, stores or commits any offsets; automatic commit and offset storage are disabled.
- Retry only explicitly identified non-fatal coordinator errors in a read-only `Committed` call: `GroupCoordinatorNotAvailable`, `GroupLoadInProgress`, `NotCoordinatorForGroup`, `Local_WaitCoord`. Handle per-partition errors only if every error is one of those transient errors. Other errors fail immediately. A native request timeout is not silently treated as an unset offset.
- Use a monotonic `Stopwatch`, the original ten-second offset-read budget, remaining time for each Kafka request and cancellation-aware delays of at most 250 ms. Cancellation is checked between synchronous Kafka calls; the native call itself is bounded by the remaining timeout. The added preflight is a separate bounded read, not a guarantee of coordinator availability for all subsequent operations. Log retry occurrences; exhausted coordinator retries fail with group/topic/partition context and the last exception.
- Return the actual offset immediately on a successful read. Never retry a wrong offset value, assertion, SQL operation, commit, full test, or Replay Runner invocation.

API references: [Confluent .NET error codes](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.ErrorCode.html), [IConsumer.Committed](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.IConsumer-2.html), [TopicPartitionOffsetException](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.TopicPartitionOffsetException.html).

## 4. Preserved guarantees and scope

All eleven original committed-offset assertions are preserved, with asynchronous reads replacing synchronous reads. The existing six replay scenarios retain their SQL, manifest, duplicate/quarantine, late-record, retention-gap and live-group isolation checks. The change adds one explicit assertion of an unused live test group's offset; it adds no test case and changes no expected values.

No application code, Kafka/SQL settings, migrations, production retry semantics, or global test parallelism change. No arbitrary timeout increase, automatic test rerun or weakened failure assertion. A failure inside the actual runner still fails the test. The changes reduce a test-readiness/observation risk, not a proven fix for the exact historical failure. The transient-error branch needs runtime evidence if it is exercised; a green run alone does not demonstrate that the branch was reached or that all flakes have been eliminated.

## 5. Validation gate

Keep ordinary Kubernetes workloads paused and Docker Desktop running. Run the existing full Analytics integration project once independently (Release, Microsoft.Testing.Platform / xUnit v3):

```powershell
dotnet test tests/ConferenceProFlow.Analytics.IntegrationTests/ConferenceProFlow.Analytics.IntegrationTests.csproj --configuration Release -- --parallel none
```

Expected count: 78, including the six replay cases. Record the actual result and any original failure output. No need to run the six replay cases separately if the full project passes. If a failure recurs, inspect the exact test, first exception, stack trace and whether the failure occurred during the probe, offset assertion or application runner. Do not blanket-retry the tests.

The package was statically checked against the baseline. The preparation environment has no .NET SDK or Docker execution; compilation and runtime validation remain pending on the developer machine and CI. M6.2C will record the confirmed local results from A/B and improve CI diagnostics while preserving normal CI test execution.
