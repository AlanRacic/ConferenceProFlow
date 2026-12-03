# M6.2C — Replay OffsetFetch reliability and CI diagnostics

**Issue:** #67 — Test Suite & CI Reliability  
**Baseline:** `14f2d6c78d7ca2726e5f3af816ca560bace1fdbc` (M6.1 merge)  
**Date:** 3 December 2026  
**Status:** M6.2A–C local validation reported successful on 3 December 2026; PR CI and report publication pending. This document supersedes the pending local gates in the earlier A/B preparation records, not their historical evidence.

## 1. Evidence from original CI attempts

| Run / first attempt | Result | Exact failed path |
|---|---|---|
| [#40](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/45605848904/attempts/1) | Failed, later passed | Registration broken-SQL redelivery test: transient queue-state observation timeout. |
| [#48](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/46622116079/attempts/1) | 411/412, later passed | Registration finalization metrics test: expected 4, actual 6. |
| [#60](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/47085370106) | 412/412 passed | M6.1 PR, before reliability changes. |
| [#61](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/47086373276/attempts/1), job 144183420227 | 411/412; failed | M6.1 merge push, before reliability changes. `CompletedReplay_RefusesResume_AndFreshRunCannotReuseCommittedGroupEvenWithoutManifest`. |

Run #61 is new evidence recovered after M6.2B. The stack trace identifies `Confluent.Kafka.KafkaException: Broker: Not coordinator` at `Consumer.Committed` -> `KafkaAnalyticsReplayRunner.GetCommittedOffsets` (line 309) -> `RunAsync` (line 119), called by the replay integration test (line 241 in the original revision). Restore, Release build and Docker checks succeeded. This is a failure inside the application replay runner, not only in a test-side offset observer. It confirms the failing operation, not the broker's exact coordinator transition or the cause of every previously observed Analytics failure. No rerun was triggered as part of this review.

M6.2A and B remain valid targeted test changes; both independent Release integration project runs were reported successful (Registration expected 53, Analytics expected 78, both with `--parallel none`). Their full outputs/counts were not supplied in this turn. Those runs do not establish normal parallel CI success or prove the coordinator error was exercised. The failed master run uses the old code and cannot be attributed to the uncommitted changes.

## 2. Targeted production correction, justified by new evidence

The one-shot bounded Kafka replay makes read-only committed-offset queries at fresh-group validation and before calculating resume positions. The original implementation fails immediately on a coordinator error. A test-fixture probe alone cannot guarantee that a newly constructed consumer's subsequent read succeeds.

- Add an internal `KafkaReplayOffsetReader` for the two `Committed` reads. Retry only non-fatal `GroupCoordinatorNotAvailable`, `GroupLoadInProgress`, `NotCoordinatorForGroup`, and `Local_WaitCoord`. If an exception reports partition-level errors, all failed partitions must have one of those non-fatal codes; discard the partial response and repeat the complete read.
- Preserve the existing 15-second budget **per offset-read operation**, using monotonic elapsed time and remaining native request timeout. Use a cancellation-aware delay of up to 250 ms. Cancellation is observed between synchronous native calls; the native call has a bounded timeout. Log retry context. Expired budget throws with the last coordinator error; non-coordinator/fatal errors propagate immediately. An actual successful response is returned unchanged.
- Do not retry commits, record handling, SQL writes, the whole replay or assertions. Do not treat errors as unset offsets. Existing fresh-group refusal, snapshot boundaries, retention-gap detection, SQL-first persistence, manifest updates and explicit resume remain unchanged. The production replay still fails safely if offsets cannot be read.
- Add 12 deterministic-input policy cases in `KafkaReplayOffsetReaderTests` (no external infrastructure). They cover unchanged successful read, four transient codes, partition retry and mixed errors, permanent/native timeout/fatal cases, cancellation and exhausted budget. The exhaustion case waits for a short real budget; it is not a virtual-clock test.

Relevant source/API references: [Confluent ErrorCode](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.ErrorCode.html), [IConsumer.Committed](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.IConsumer-2.html), [TopicPartitionOffsetException](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.TopicPartitionOffsetException.html).

## 3. CI diagnostics without changing test scheduling

All five existing test projects use xUnit v3 4.0.2; `global.json` selects Microsoft.Testing.Platform. Baseline run #60 installed .NET SDK 10.0.404. Keep the existing checkout, restore, Release build, Docker check, one solution-wide test invocation, normal parallel execution, 30-minute job limit, and read-only workflow permission. Add the xUnit-native `--report-xunit-trx` option, not the VSTest `--logger trx` or an uninstalled report extension. The .NET SDK 10.0.402+ supports per-module results layout; use a temporary runner directory to prevent filename collisions. No NuGet package change is required by this design.

A successful test step must produce five TRX reports (one per existing project). Failure of the test command remains failure of the job; no `continue-on-error` or retry. Upload available TRX files even after failure, unless the run was cancelled, using a distinct artifact name per run/attempt and seven-day retention. A successful test step with absent reports is a diagnostics failure; an unsuccessful test step may have partial/no reports after a crash. Keep the original console logs as the authoritative fallback. A summary lists test step outcome and report paths; it is not a substitute for the CI conclusion or actual test counts. Only test reports are uploaded (not environment dumps, local secrets or database snapshots). Reports may contain test output, so use synthetic data only in the public repository.

References: [xUnit v3 MTP options](https://xunit.net/docs/getting-started/v3/microsoft-testing-platform), [.NET MTP CLI](https://learn.microsoft.com/dotnet/core/tools/dotnet-test-mtp), [GitHub upload-artifact](https://github.com/actions/upload-artifact).

## 4. Validation gates

Local validation was reported successful by the developer on 3 December 2026. The first M6.2C Release build produced six `xUnit1051` warnings in the new offset-reader tests. The test calls were updated to pass `TestContext.Current.CancellationToken`; the deliberate cancellation test uses a linked token source. The build was then repeated and the remaining prescribed local checks were reported successful. No analyzer suppression, business-assertion change, or application timeout increase was introduced by this warning correction. The final local console output and TRX file have not been independently inspected; exact local test counts remain unverified.

- [x] Release build of the solution after the warning correction (developer-reported).
- [x] Targeted Replay namespace tests in Release with local serial execution (developer-reported). Full CI will cover these tests and the unchanged suites; no additional full local regression run is required for this step.
- [x] Registration UnitTests and native TRX generation in a temporary directory outside Git (developer-reported).
- [ ] PR CI with normal solution execution: expected **424** tests (baseline 412 + 12), all five projects, no failures or skipped tests expected. Verify actual counts, report artifact, summary, and final job status. If results differ, investigate before merge.
- [ ] Check the original failing attempts and actual new CI evidence before declaring M6.2 complete. A passing run demonstrates regression coverage, not statistical elimination of all flakes. No production capacity or availability guarantee is implied.

The preparation environment did not independently execute the .NET/Docker tests. Local validation is based on the developer’s report. The changed workflow still requires PR CI validation, including test counts and publication of all five TRX reports. No source changes have been pushed by the assistant.
