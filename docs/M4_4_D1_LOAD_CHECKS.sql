-- M4.4D1 — READ-ONLY, local post-run diagnostic queries for a single new 2/s load session.
-- Run in SQL Server Object Explorer against the same LOCAL SQL Server instance.
-- Set expected accepted count to ACTUAL k6 counter; 2/s over 60s aims for ~120, not a fixed count.
-- Do not run these cross-database queries from application services.
SET NOCOUNT ON;
DECLARE @SessionIdText nvarchar(36) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
DECLARE @ExpectedAccepted int = 121; -- REPLACE with actual cpf_m44d1_registrations_accepted.
IF @SessionId IS NULL
    THROW 51001, 'Replace placeholder with valid NEW D1 SessionId.', 1;
IF @ExpectedAccepted < 0 OR @ExpectedAccepted > 250
    THROW 51002, 'ExpectedAccepted must be the actual 0..250 accepted k6 count.', 1;

-- A. Registration truth. After catch-up: Pending=0, Confirmed=accepted, Rejected=0.
SELECT COUNT(*) AS Total,
       COALESCE(SUM(CASE WHEN Status = 0 THEN 1 ELSE 0 END), 0) AS Pending,
       COALESCE(SUM(CASE WHEN Status = 1 THEN 1 ELSE 0 END), 0) AS Confirmed,
       COALESCE(SUM(CASE WHEN Status = 2 THEN 1 ELSE 0 END), 0) AS Rejected,
       CASE WHEN COUNT(*) = @ExpectedAccepted THEN N'PASS' ELSE N'CHECK' END AS MatchesK6Accepted
FROM [ConferenceProFlowRegistration].[dbo].[Registrations]
WHERE SessionId = @SessionId;

-- B. Capacity / oversell guard.
SELECT SessionId, Capacity, ReservedCount,
       CASE WHEN Capacity = 250 AND ReservedCount >= 0 AND ReservedCount <= Capacity
            THEN N'PASS' ELSE N'FAIL' END AS CapacityInvariant,
       CASE WHEN ReservedCount = (
           SELECT COUNT(*) FROM [ConferenceProFlowRegistration].[dbo].[Registrations]
           WHERE SessionId = @SessionId AND Status = 1)
            THEN N'PASS' ELSE N'CHECK' END AS ReservedEqualsConfirmed
FROM [ConferenceProFlowAllocation].[dbo].[SessionInventories]
WHERE SessionId = @SessionId;

-- C. SQL-persisted business finalization latency (milliseconds); separate from k6 HTTP latency.
;WITH Finalized AS (
    SELECT CAST(DATEDIFF_BIG(millisecond, CreatedAtUtc, UpdatedAtUtc) AS float) AS DurationMs
    FROM [ConferenceProFlowRegistration].[dbo].[Registrations]
    WHERE SessionId = @SessionId AND Status IN (1, 2)
      AND UpdatedAtUtc IS NOT NULL AND UpdatedAtUtc >= CreatedAtUtc
), Stats AS (
    SELECT COUNT(*) OVER () AS Samples,
           AVG(DurationMs) OVER () AS MeanMs,
           PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY DurationMs) OVER () AS P50Ms,
           PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY DurationMs) OVER () AS P95Ms,
           PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY DurationMs) OVER () AS P99Ms,
           MAX(DurationMs) OVER () AS MaxMs
    FROM Finalized
)
SELECT COALESCE(MAX(Samples), 0) AS FinalizedSamples,
       CAST(MAX(MeanMs) AS decimal(18,2)) AS MeanMs,
       CAST(MAX(P50Ms) AS decimal(18,2)) AS P50Ms,
       CAST(MAX(P95Ms) AS decimal(18,2)) AS P95Ms,
       CAST(MAX(P99Ms) AS decimal(18,2)) AS P99Ms,
       CAST(MAX(MaxMs) AS decimal(18,2)) AS MaxMs
FROM Stats;

-- D. Messaging stages; may lag briefly after k6 completes. Repeat SELECT queries ONLY.
SELECT COUNT(*) AS RegistrationOutboxTotal,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS RabbitMQPublished
FROM [ConferenceProFlowRegistration].[dbo].[OutboxMessages]
WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId;

SELECT COUNT(*) AS AllocationInboxTotal,
       COALESCE(SUM(CASE WHEN ProcessedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AllocationInboxProcessed
FROM [ConferenceProFlowAllocation].[dbo].[InboxMessages]
WHERE SessionId = @SessionId;

SELECT COUNT(*) AS AllocationResultOutboxTotal,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AllocationResultPublished
FROM [ConferenceProFlowAllocation].[dbo].[AllocationOutboxMessages]
WHERE AllocationId IN (
    SELECT Id FROM [ConferenceProFlowAllocation].[dbo].[Allocations]
    WHERE SessionId = @SessionId
);

SELECT COUNT(*) AS AnalyticsOutboxTotal,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AnalyticsOutboxPublished
FROM [ConferenceProFlowRegistration].[dbo].[AnalyticsOutboxMessages]
WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId;

-- E. Analytics projection / idempotent processed events.
SELECT SessionId, ConfirmedCount, RejectedCount, UpdatedAtUtc
FROM [ConferenceProFlowAnalytics].[dbo].[SessionRegistrationStats]
WHERE SessionId = @SessionId;

SELECT COUNT(*) AS AnalyticsProcessedEventCount
FROM [ConferenceProFlowAnalytics].[dbo].[ProcessedAnalyticsEvents]
WHERE SessionId = @SessionId;

-- After catch-up, expect Confirmed = @ExpectedAccepted, Pending=0, Rejected=0,
-- ReservedCount = confirmed and Analytics confirmed/events = confirmed. Never force POST retries.
