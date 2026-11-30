-- M4.4C1 — READ-ONLY, HUMAN-ONLY cross-service validation of one NEW baseline session.
-- Do NOT use cross-database queries in any application service.
-- Run after k6 ends; repeat read-only queries after bounded time for downstream catch-up.
-- Verify the actual accepted count from the k6 output (do not assume 60 if dropped/failed).
SET NOCOUNT ON;
DECLARE @SessionIdText nvarchar(36) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
DECLARE @ExpectedAccepted int = 60; -- Edit to actual k6 cpf_baseline_registrations_accepted, if different.
IF @SessionId IS NULL
    THROW 51001, 'Replace placeholder with the NEW SessionId.', 1;

-- A. Registration truth: target is 60 accepted and eventually 60 Confirmed, 0 Rejected,
--    0 Pending if the k6 run started all 60 planned arrivals successfully.
SELECT COUNT(*) AS Total,
       COALESCE(SUM(CASE WHEN Status = 0 THEN 1 ELSE 0 END), 0) AS Pending,
       COALESCE(SUM(CASE WHEN Status = 1 THEN 1 ELSE 0 END), 0) AS Confirmed,
       COALESCE(SUM(CASE WHEN Status = 2 THEN 1 ELSE 0 END), 0) AS Rejected,
       CASE WHEN COUNT(*) = @ExpectedAccepted THEN 'PASS' ELSE 'CHECK' END AS MatchesK6Accepted
FROM [ConferenceProFlowRegistration].[dbo].[Registrations]
WHERE SessionId = @SessionId;

-- B. Capacity source of truth: cannot exceed 100. At full completion should equal Confirmed.
SELECT SessionId, Capacity, ReservedCount,
       CASE WHEN ReservedCount <= Capacity THEN 'PASS' ELSE 'FAIL' END AS CapacityInvariant
FROM [ConferenceProFlowAllocation].[dbo].[SessionInventories]
WHERE SessionId = @SessionId;

-- C. SQL-created -> SQL-committed finalization latency, in milliseconds.
--    This is not k6 POST latency and not client GET polling latency.
--    Computed from CreatedAtUtc and UpdatedAtUtc. Cross-check field semantics if changed.
WITH Finalized AS (
    SELECT Status,
           CAST(DATEDIFF_BIG(millisecond, CreatedAtUtc, UpdatedAtUtc) AS float) AS DurationMs
    FROM [ConferenceProFlowRegistration].[dbo].[Registrations]
    WHERE SessionId = @SessionId AND Status IN (1, 2) AND UpdatedAtUtc IS NOT NULL
)
SELECT DISTINCT
       COUNT(*) OVER () AS FinalizedSamples,
       CAST(AVG(DurationMs) OVER () AS decimal(18, 2)) AS MeanMs,
       CAST(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY DurationMs) OVER () AS decimal(18, 2)) AS P50Ms,
       CAST(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY DurationMs) OVER () AS decimal(18, 2)) AS P95Ms,
       CAST(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY DurationMs) OVER () AS decimal(18, 2)) AS P99Ms,
       CAST(MAX(DurationMs) OVER () AS decimal(18, 2)) AS MaxMs
FROM Finalized;

-- D. Durable business stages.
SELECT COUNT(*) AS RequestOutboxCount,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS RequestOutboxPublished
FROM [ConferenceProFlowRegistration].[dbo].[OutboxMessages]
WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId;

SELECT COUNT(*) AS AllocationInboxCount,
       COALESCE(SUM(CASE WHEN ProcessedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AllocationInboxProcessed
FROM [ConferenceProFlowAllocation].[dbo].[InboxMessages]
WHERE SessionId = @SessionId;

SELECT COUNT(*) AS AllocationResultOutboxCount,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AllocationResultsPublished
FROM [ConferenceProFlowAllocation].[dbo].[AllocationOutboxMessages]
WHERE AllocationId IN
      (SELECT Id FROM [ConferenceProFlowAllocation].[dbo].[Allocations] WHERE SessionId = @SessionId);

SELECT COUNT(*) AS AnalyticsOutboxCount,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AnalyticsOutboxPublished
FROM [ConferenceProFlowRegistration].[dbo].[AnalyticsOutboxMessages]
WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId;

SELECT SessionId, ConfirmedCount, RejectedCount, UpdatedAtUtc
FROM [ConferenceProFlowAnalytics].[dbo].[SessionRegistrationStats]
WHERE SessionId = @SessionId;

SELECT COUNT(*) AS AnalyticsProcessedEventCount
FROM [ConferenceProFlowAnalytics].[dbo].[ProcessedAnalyticsEvents]
WHERE SessionId = @SessionId;
-- After catch-up, when 60 accepted and 60 fully processed, stages should reconcile to 60.
-- If data are incomplete, do NOT rerun POST; wait and rerun these SELECT statements only.
