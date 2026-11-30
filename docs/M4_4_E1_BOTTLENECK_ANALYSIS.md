# M4.4E1 — First Bottleneck Analysis (without new load)

**Status (2026-11-30):** E1 SQL comparison completed. D1 and D2 SQL session results are now verified. E2 subsequently localized the dominant additional delay to the first messaging leg; see the E2 update below.

## Goal

Compare existing D1 (2/s, SQL-confirmed 121) and D2 (5/s, Grafana raw counters reached 301) runs using **the same SQL latency definition and independent business truth**. Determine whether the higher offered arrival rate increased queueing and whether the backlog drained. No additional application writes or k6 replay are needed at this step.

## Confirmed observations before analysis

- D1 Registration SQL: **121 finalized Confirmed, 0 Pending, SQL mean 7,831.49 ms, P95 10,655.00 ms**.
- D2 SQL: **301 Confirmed, 0 Pending, Allocation reserved 301 / capacity 500, Analytics processed 301, AllocationInvariant PASS**. D2 sampled Grafana pending Outbox peak **~55**, oldest pending age **~11 s**, both later zero.
- D1 sampled Outbox peak **~5**, age **~2–2.5s** (not exact true maxima).
- D1 Prometheus histogram estimated P95 ~19.95s; D2 Grafana histogram displayed ~48.8s. These are **not directly session-specific** or exact quantiles.
- D2 SQL finalization: **Mean 23,835.81 ms; P50 24,555.00 ms; P95 35,879.00 ms; P99 38,320.00 ms; Max 38,759.00 ms** (301 samples). Original k6 terminal summaries **remain unavailable**.

## Step 1 — Preserve existing results

In Visual Studio 2026, keep the branch `feature/k6-performance-baseline`. Do not create a new performance session. Do not run k6 again. Keep the existing Docker SQL Server running. Application services are **not required** for read-only SQL analysis.

## Step 2 — Compare the two test sessions in SQL

1. Open **View → SQL Server Object Explorer**; select local `ConferenceProFlowRegistration` on the same SQL Server instance as Allocation and Analytics.
2. Open **New Query** and copy the complete contents of `docs/M4_4_E1_COMPARE_SESSIONS.sql`.
3. Replace the two placeholder GUIDs with the actual **D1 and D2 SessionIds** from the .http responses or your previous local SQL query. Do not use any GUID from examples.
4. Execute. The script reads only; it shows session totals/consistency and SQL mean/P50/P95/P99/Max for **each** profile.
5. Recorded D2 SQL P95 **35,879 ms** and verified D1 **10,655 ms**. Compare SQL P95 to SQL P95, not Grafana P95 to SQL P95.
6. The E1 SQL comparison already verified D2 business state and Analytics processed count. If detailed Outbox publication counts are needed, run `docs/M4_4_D2_LOAD_CHECKS.sql` (read-only, same actual D2 SessionId). Do not set `@ExpectedAccepted` from Grafana's 301 unless k6 output independently confirms 301.

## Step 3 — Diagnose observed queueing without assigning blame

Observe that a sampled Outbox backlog of ~55 and row age of ~11s at 5/s is **consistent with temporary queuing**, not by itself proof of a stalled publisher or DB bottleneck. Investigate these distinct intervals (if traces/logs exist):

- **Registration API:** Participant POST and Registration POST durations (k6/custom metrics); distinguish API acceptance from finalization.
- **Registration Outbox:** elapsed creation-to-publication and wait until next polling batch. Inspect actual poll interval, batch size, SQL errors, retries and publisher confirmations before attributing delay.
- **Allocation Worker:** persisted Inbox receive → processing → Allocation Result Outbox publication; look at backlog and retry/processing metrics.
- **Registration reconciliation:** Allocation result receipt and SQL finalization. Compare session SQL timestamps to relevant tracing spans.
- **Analytics Kafka:** downstream processing can lag after the Registration status becomes final; distinguish event publication/consumption from Registration finalization latency.
- **Local environment:** SQL Server resource contention, log volume, Docker CPU/memory constraints and other running test suites.

## Step 4 — Interpret monitoring correctly

- A 10-minute `rate()` graph smooths a 60-second workload. A spike/burst may still look as a lower operations/s value on the dashboard.
- Grafana raw counters are process-lifetime values that can reset; they may include retry attempts and do not identify a session.
- Outbox backlog gauges sample SQL periodically and may miss the true peak; no precise peak claim is valid from the plotted samples.
- `histogram_quantile()` on default bucket boundaries can produce approximate plateaus near bucket bounds. Prefer **session SQL** to compute exact sample quantiles; use histograms as operational trend indicators.

## Decision before optimization or a bigger load

- [x] D2 SQL count, Pending, Confirmed, Rejected, Allocation reserved and Analytics processed events reconciled.
- [x] D2 mean/P50/P95/P99 in SQL recorded and compared against D1 **using identical latency definition**; SQL P95 rose **~3.37×**.
- [ ] k6 accepted, dropped iterations and HTTP failures reconciled where available; missing figures identified.
- [x] Monitoring emitted Registration / Outbox / Allocation / Analytics series during D2; sampled backlog subsequently drained.
- [x] Suspected queueing is framed as a **hypothesis** with sampled backlog + increased SQL latency, not as a proven component bottleneck.

**Next stage:** M4.4E2 — targeted trace/timestamp diagnosis based on SQL difference. Avoid premature architecture changes or tuning solely to make one 60-second local run appear faster.


## E1 decision (updated after comparison)

D1 → D2 offered-load ratio: **2.5×**. SQL finalization **mean increased 3.04×** and **P95 increased ~3.37×** (10.655 s → 35.879 s). SQL business state reconciles in both runs. Observed pending Outbox and row age increased during D2, then drained. This is strong evidence that **asynchronous waiting becomes more pronounced at 5/s**, but **the responsible stage is not yet isolated**. Continue to **M4.4E2 stage-by-stage SQL timestamp analysis**. Do not tune publisher polling, batching, RabbitMQ or SQL until the stage evidence supports that choice.

## E2 follow-up — diagnosis completed

The corrected E2 query returned 121/301 samples for every stage. Stage 02 (creation to Allocation Inbox receipt) accounts for about 12.4 s of the approximately 16.0 s increase in mean finalization latency (~77%). The Registration Outbox publication stage shows a similar P95 increase (~4.9 s to ~27.2 s). The strongest evidence therefore points to the first messaging leg, with Registration Outbox polling/batching the first mechanism to validate in the current source. Allocation inbox wait/processing also grows; Kafka publication happens after finalization. See `M4_4_E2_STAGE_DIAGNOSTICS.md` for the stage results and interpretation limits. M4.4F records the baseline and validation; M4.5 tests targeted changes, not M4.4.
