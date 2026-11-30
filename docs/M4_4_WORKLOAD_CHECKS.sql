-- M4.4B1 — READ-ONLY, human-only cross-database diagnostic.
-- Service code must never query another service's database.
-- Use the SAME fresh SessionId from HTTP 02 and SQL seed.
SET NOCOUNT ON;
DECLARE @SessionIdText nvarchar(36) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
IF @SessionId IS NULL
    THROW 51001, 'Replace the placeholder with your fresh SessionId.', 1;

-- A. Registration source of truth: after five successful iterations, 5 total,
--    0 Pending, 3 Confirmed and 2 Rejected.
SELECT COUNT(*) AS Total,
       COALESCE(SUM(CASE WHEN Status = 0 THEN 1 ELSE 0 END), 0) AS Pending,
       COALESCE(SUM(CASE WHEN Status = 1 THEN 1 ELSE 0 END), 0) AS Confirmed,
       COALESCE(SUM(CASE WHEN Status = 2 THEN 1 ELSE 0 END), 0) AS Rejected
FROM [ConferenceProFlowRegistration].[dbo].[Registrations]
WHERE SessionId = @SessionId;

-- B. Capacity integrity: 3 reserved out of 3; never > Capacity.
SELECT SessionId, Capacity, ReservedCount,
       CASE WHEN ReservedCount <= Capacity THEN 'PASS' ELSE 'FAIL' END AS CapacityInvariant
FROM [ConferenceProFlowAllocation].[dbo].[SessionInventories]
WHERE SessionId = @SessionId;

-- C. Durable Registration Outbox requests; five records expected after all POSTs.
SELECT COUNT(*) AS RequestOutboxCount,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS RequestOutboxPublished
FROM [ConferenceProFlowRegistration].[dbo].[OutboxMessages]
WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId;

-- D. Durable Allocation Inbox decisions and Result Outbox publications.
SELECT COUNT(*) AS AllocationInboxCount,
       COALESCE(SUM(CASE WHEN ProcessedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AllocationInboxProcessed
FROM [ConferenceProFlowAllocation].[dbo].[InboxMessages]
WHERE SessionId = @SessionId;

SELECT COUNT(*) AS AllocationResultOutboxCount,
       COALESCE(SUM(CASE WHEN PublishedAtUtc IS NOT NULL THEN 1 ELSE 0 END), 0) AS AllocationResultsPublished
FROM [ConferenceProFlowAllocation].[dbo].[AllocationOutboxMessages]
WHERE AllocationId IN
      (SELECT Id FROM [ConferenceProFlowAllocation].[dbo].[Allocations]
       WHERE SessionId = @SessionId);

-- E. Registration Analytics Outbox and Analytics projection after Kafka catch-up.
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
-- Expected eventually: 5 processed events; Analytics ConfirmedCount=3, RejectedCount=2.
-- If C/D/E lag, wait for workers and re-run READ-ONLY checks, never duplicate POST.
