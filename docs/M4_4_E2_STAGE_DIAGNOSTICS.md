# M4.4E2 — Targeted Stage Timing Diagnostics (read-only)

## Why this step

Session-specific SQL comparison established:

- D1 (2 attempts/s): 121 confirmed; finalization mean **7.831 s**, P95 **10.655 s**.
- D2 (5 attempts/s): 301 confirmed; finalization mean **23.836 s**, P95 **35.879 s**.
- D2 sampled Outbox pending gauge reached ~55 vs ~5 in D1, then returned to zero.

The 2.5× increase in offered traffic coincides with ~3.37× SQL P95 finalization. This **does not yet prove which component is slow**. The first aim is to partition waiting into known persisted transitions.

## Procedure in Visual Studio 2026

1. Open **Docker Desktop** and ensure local SQL Server is running. If needed, from `C:\work\ConferenceProFlow`: `docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka up -d`.
2. Keep the current `feature/k6-performance-baseline` branch. Do **not** run k6, reset Kafka, apply migrations or create new sessions.
3. In **View → SQL Server Object Explorer**, select `ConferenceProFlowRegistration` on the same SQL instance that hosts the Allocation DB.
4. Open **New Query**; paste the full content of `docs/M4_4_E2_STAGE_TIMING.sql`.
5. Replace the **D1 and D2 SessionId placeholders** with real GUIDs from your existing E1 SQL script/previous local run. These are the **same sessions** used for the 121/301 comparison.
6. Click **Execute**. This only reads persisted rows, does not alter anything and does not require the application services running.
7. Collect **all result grids**. Pay attention to the per-stage **Samples**, **MeanMs**, **P95Ms**, and any missing-stage rows. Compare like-for-like stages between D1 and D2; never compare a stage with fewer complete samples without noting the selection effect.

## Timing stages and interpretative limits

| Stage | Source timestamps | What it approximates |
| --- | --- | --- |
| Registration created → RabbitMQ Outbox marked published | Registration `CreatedAtUtc` → Registration Outbox `PublishedAtUtc` | Waiting + publisher cycle + broker confirmation + SQL publication record |
| Registration created → Allocation Inbox received | Registration `CreatedAtUtc` → Allocation Inbox `ReceivedAtUtc` | First-leg end-to-end delay, including broker/consumer reception |
| Allocation Inbox received → processed | Allocation Inbox `ReceivedAtUtc` → `ProcessedAtUtc` | Time in inbox pending + processor work |
| Inbox processed → Registration final status | Allocation Inbox `ProcessedAtUtc` → Registration `UpdatedAtUtc` | Allocation result Outbox publishing + RabbitMQ result consumer + reconciliation (plus any scheduling) |
| Registration created → final status | Registration `CreatedAtUtc` → `UpdatedAtUtc` | **Authoritative SQL business finalization latency** |
| Final status → Analytics Kafka Outbox published | Registration `UpdatedAtUtc` → Analytics Outbox `PublishedAtUtc` | Kafka publication after finalization; NOT part of finalization latency |

**Important:** Different services write timestamps after distinct transactions; publication can be confirmed by a broker before its SQL `PublishedAtUtc` is committed, so timestamps across services are not a perfectly monotonic trace. SQL measurement includes wall-clock scheduling; it is not pure CPU processing time. Counters may have retries / duplicates. The SQL script uses first/earliest per-registration records and reports sample counts so missing correlations remain visible.

## Next decision

- If the largest D1→D2 P95 growth is **created → RabbitMQ published**, inspect Registration Outbox polling period, batch size, SQL query plans, retries and publisher confirms.
- If **Inbox received → processed** dominates, inspect Allocation Worker scheduling, inbox processing, SQL resource contention and capacity transaction duration.
- If **Inbox processed → final** dominates, inspect Allocation Result Outbox publisher, consumer/reconciliation polling and SQL writes.
- If there are many missing correlations or negative durations, audit message contracts / JSON property mapping and trace timestamps **before** drawing conclusions.
- Kafka Analytics after finalization must be investigated separately from Registration finalization latency.

Do **not** optimize or introduce more load yet. Share the E2 result grids first. We can then decide if a focused Jaeger replay / trace query or a targeted query-plan check is warranted.

---

## E2 results — 2026-11-30

The corrected SQL script executed successfully. Both result grids were supplied as screenshots. Every stage contains the full finalized sample set (121 D1, 301 D2); no row was excluded by the missing/non-monotonic timestamp filter for these six stage definitions.

| Correlation coverage | D1 — 2/s | D2 — 5/s |
| --- | ---: | ---: |
| Finalized Registration rows | 121 | 301 |
| RabbitMQ Outbox published rows | 121 | 301 |
| Allocation Inbox received rows | 121 | 301 |
| Allocation Inbox processed rows | 121 | 301 |
| Analytics Outbox published rows | 121 | 301 |

### Stage duration summary (seconds)

Values are deliberately rounded from the screenshots; the underlying SQL grid reports milliseconds. Stage 05 values are also recorded with greater precision in the E1 ledger. No raw tabular export was supplied.

| Stage | D1 mean | D2 mean | D1 P95 | D2 P95 |
| --- | ---: | ---: | ---: | ---: |
| 01 Create → Registration RabbitMQ Outbox published | ~2.7 | ~15–16 | ~4.9 | ~27.2 |
| 02 Create → Allocation Inbox received | ~2.7 | ~15.1 | ~4.9 | ~27.2 |
| 03 Allocation Inbox received → processed | ~1.3 | ~3.9 | ~2.1 | ~5.2 |
| 04 Allocation Inbox processed → finalized | ~3.8 | ~4.8 | ~5.2 | ~7.8 |
| 05 Registration created → finalized | 7.831 | 23.836 | 10.655 | 35.879 |
| 06 Finalized → Kafka Analytics Outbox published | ~0.6 | ~1.1 | ~1.2 | ~1.9 |

### Diagnosis

- The first leg (stage 02) increases by approximately 12.4 s in mean duration, versus approximately 16.0 s of total mean finalization growth. Thus **roughly three quarters (about 77%) of the additional mean finalization delay** are localized before Allocation Inbox receipt, not in Kafka Analytics. This uses the non-overlapping stage 02, 03 and 04 intervals with full samples; it is not a decomposition of P95.
- Stage 01 exhibits nearly the same large growth in P95 as stage 02. Together with the sampled Registration Outbox backlog/age observations, this identifies the Registration-to-RabbitMQ publication path as the primary investigation target. The timings do not individually isolate SQL scheduling, queue selection, RabbitMQ confirmations or the publication-state save.
- Stage 03 also worsens. Stage 04 increases more modestly. They remain secondary investigation targets; do not tune them simultaneously with the first change.
- Stage 06 occurs after business finalization and cannot explain the earlier finalization latency.
- Persisted publication and receipt timestamps can cross because broker acceptance and database saves are distinct. Independent minima grouped by RegistrationId are historical proxies, not message-by-message distributed tracing or proof of zero redeliveries. The observed full sample coverage validates the diagnostic on these two datasets, not the general reliability of the timestamp technique.

### Implementation evidence and M4.5 handoff

The archived M4.3C3B `OutboxPublisherService.cs` contains `PollingInterval = TimeSpan.FromSeconds(5)`, `BatchSize = 20`, one call to `PublishPendingMessagesAsync` followed by `Task.Delay` in each loop, `.Take(BatchSize)`, sequential publication, awaited `BasicPublishAsync`, publisher confirmations and per-message `SaveChangesAsync` after success. This is a credible scheduling/throughput constraint for a single publisher instance: a continuously backlogged healthy loop has an idealized ceiling of 20 / 5 = 4 attempted rows/s, before query, publishing and persistence overhead. A real cycle is 5 s plus work time. This is not a measured sustained throughput limit or proof that all delays stem from polling. Confirm the current working-tree source matches this behavior before implementing M4.5.

**Decision:** M4.4E2 SQL validation is complete. Keep the existing baseline and code unchanged; proceed to M4.4F report and regression/Git validation. In M4.5 capture a fresh controlled reference with raw k6 output, then test one bounded publisher scheduling change against the same workload and configuration. Preserve publisher confirmations, retry eligibility, durable publication state, ordering policy, cancellation and at-least-once/idempotent behavior. Measure the first leg, total finalization, backlog drain, HTTP acceptance/errors/dropped iterations and correctness before making additional changes.
