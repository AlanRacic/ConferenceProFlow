# ConferenceProFlow — M4.5 run record (copy outside Git per run)

Use `Not measured` or `Not emitted` where appropriate. Do not substitute zero for missing data. Record units explicitly. Attach raw log and SQL/Grafana evidence. Keep all invalid or interrupted runs.

| Run identity | Value |
| --- | --- |
| Label (BEFORE/AFTER + rate + repetition) | TBD |
| Session GUID (local only) | TBD |
| HEAD / baseline runtime SHA | TBD |
| Environment record filename | TBD |
| Started / ended UTC | TBD |
| Profile (2 or 5 offered iterations/s, 60 s) | TBD |
| Capacity / initial reserved | TBD |
| Prior backlog drained / health smoke exit / quiet interval | TBD |
| Effective run configuration, tracing/exporter flags, instance count | TBD |
| Dataset growth, host background load, deviations | TBD |
| k6 exit code / thresholds | TBD |

## k6 synchronous workload (source: k6-output.txt)

| Metric | Value |
| --- | ---: |
| Completed iterations | TBD |
| Dropped iterations / threshold | TBD |
| Participants created | TBD |
| Registrations accepted | TBD |
| Iteration success rate | TBD |
| HTTP failure rate | TBD |
| Participant POST errors | TBD |
| Registration POST errors | TBD |
| Registration POST duration samples | TBD |
| Registration POST mean (ms) | TBD |
| Registration POST P50 (ms) | TBD |
| Registration POST P95 (ms) | TBD |
| Registration POST P99 (ms) | TBD |

## SQL final state (source: original D1/D2 load checks)

| Metric | Value |
| --- | ---: |
| Total / confirmed / pending / rejected | TBD |
| MatchesK6Accepted | TBD |
| Capacity / reserved count / invariants | TBD |
| Registration Outbox total / published | TBD |
| Allocation Inbox total / processed | TBD |
| Allocation result Outbox total / published | TBD |
| Analytics Outbox total / published | TBD |
| Analytics confirmed / rejected / processed events | TBD |
| Finalization samples | TBD |
| Finalization mean (ms) | TBD |
| Finalization P50 (ms) | TBD |
| Finalization P95 (ms) | TBD |
| Finalization P99 (ms) | TBD |
| Finalization max (ms) | TBD |
| First all-checks-pass observation UTC / seconds after k6 | TBD |
| 180 s budget / actual polling cadence | TBD |

## E2 stage distributions (ms; paste from pair query)

| Stage | Samples | Mean | P50 | P95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| 01 Creation -> RabbitMQ publication | TBD | TBD | TBD | TBD | TBD |
| 02 Creation -> Allocation Inbox receipt | TBD | TBD | TBD | TBD | TBD |
| 03 Inbox receipt -> processed | TBD | TBD | TBD | TBD | TBD |
| 04 Inbox processed -> registration finalized | TBD | TBD | TBD | TBD | TBD |
| 05 Creation -> finalization | TBD | TBD | TBD | TBD | TBD |
| 06 Finalized -> Kafka publication | TBD | TBD | TBD | TBD | TBD |

Correlation coverage and exclusions: TBD.

## Operational observations (source: Grafana and local logs)

| Indicator | Value |
| --- | --- |
| Absolute observed window / scrape/export settings | TBD |
| Registration RabbitMQ sampled peak pending rows | TBD |
| Registration RabbitMQ sampled oldest age peak (s) | TBD |
| Other pipelines' backlog / final backlog by pipeline | TBD |
| HTTP/publisher/Allocation/Analytics signals | TBD |
| Unexpected errors/retry/quarantine/duplicate effects | TBD |
| Host CPU/memory and Docker resources (sampled) | TBD |
| Evidence filenames | TBD |

**Run disposition:** Pending review / valid / unsuccessful / interrupted (choose one).  
**Reason and follow-up:** TBD.
