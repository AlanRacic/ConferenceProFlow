-- ConferenceProFlow M4.4E2 — READ ONLY: compare persisted event/timestamp stages.
-- Visual Studio 2026 -> SQL Server Object Explorer -> Registration database -> New Query.
-- Uses the same two D1 / D2 sessions as M4_4_E1_COMPARE_SESSIONS.sql.
-- DO NOT use sample GUIDs or rerun load; do not modify any database rows.
SET NOCOUNT ON;
DECLARE @D1Text nvarchar(36) = N'PASTE-D1-EXISTING-SESSION-GUID-HERE';
DECLARE @D2Text nvarchar(36) = N'PASTE-D2-EXISTING-SESSION-GUID-HERE';
DECLARE @D1 uniqueidentifier = TRY_CONVERT(uniqueidentifier, @D1Text);
DECLARE @D2 uniqueidentifier = TRY_CONVERT(uniqueidentifier, @D2Text);
IF @D1 IS NULL OR @D2 IS NULL OR @D1 = @D2
    THROW 51102, 'Provide two different real D1 and D2 SessionIds.', 1;

-- Result 1: stage correlation coverage; 121 vs 301 expected registration rows.
;WITH Reg AS (
    SELECT CASE WHEN r.SessionId = @D1 THEN N'D1 - 2/s' ELSE N'D2 - 5/s' END AS Profile,
           r.Id AS RegistrationId, r.SessionId, r.CreatedAtUtc, r.UpdatedAtUtc
    FROM [ConferenceProFlowRegistration].[dbo].[Registrations] r
    WHERE r.SessionId IN (@D1, @D2) AND r.Status IN (1, 2)
), OutboxPublished AS (
    SELECT TRY_CONVERT(uniqueidentifier, JSON_VALUE(o.Payload, '$.registrationId')) AS RegistrationId,
           MIN(o.PublishedAtUtc) AS PublishedAtUtc
    FROM [ConferenceProFlowRegistration].[dbo].[OutboxMessages] o
    WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(o.Payload, '$.sessionId')) IN (@D1, @D2)
    GROUP BY TRY_CONVERT(uniqueidentifier, JSON_VALUE(o.Payload, '$.registrationId'))
), Inbox AS (
    SELECT i.RegistrationId,
           MIN(i.ReceivedAtUtc) AS ReceivedAtUtc,
           MIN(i.ProcessedAtUtc) AS ProcessedAtUtc
    FROM [ConferenceProFlowAllocation].[dbo].[InboxMessages] i
    WHERE i.SessionId IN (@D1, @D2)
    GROUP BY i.RegistrationId
), AnalyticsPublished AS (
    SELECT a.RegistrationId, MIN(a.PublishedAtUtc) AS PublishedAtUtc
    FROM [ConferenceProFlowRegistration].[dbo].[AnalyticsOutboxMessages] a
    WHERE a.RegistrationId IN (SELECT RegistrationId FROM Reg)
    GROUP BY a.RegistrationId
), Combined AS (
    SELECT r.Profile, r.RegistrationId, r.CreatedAtUtc, r.UpdatedAtUtc,
           o.PublishedAtUtc AS RabbitMqOutboxPublishedAtUtc,
           i.ReceivedAtUtc AS AllocationInboxReceivedAtUtc,
           i.ProcessedAtUtc AS AllocationInboxProcessedAtUtc,
           a.PublishedAtUtc AS AnalyticsPublishedAtUtc
    FROM Reg r
    LEFT JOIN OutboxPublished o ON o.RegistrationId = r.RegistrationId
    LEFT JOIN Inbox i ON i.RegistrationId = r.RegistrationId
    LEFT JOIN AnalyticsPublished a ON a.RegistrationId = r.RegistrationId
)
SELECT Profile,
       COUNT(*) AS FinalizedRegistrationRows,
       COUNT(RabbitMqOutboxPublishedAtUtc) AS RabbitMqOutboxPublishedRows,
       COUNT(AllocationInboxReceivedAtUtc) AS AllocationInboxReceivedRows,
       COUNT(AllocationInboxProcessedAtUtc) AS AllocationInboxProcessedRows,
       COUNT(AnalyticsPublishedAtUtc) AS AnalyticsOutboxPublishedRows
FROM Combined
GROUP BY Profile
ORDER BY Profile;

-- Result 2: per-stage duration distributions (milliseconds).
-- Records with unavailable or non-monotonic timestamps are excluded *per stage*.
-- Inspect Samples from Result 2 against finalized rows from Result 1.
;WITH Reg AS (
    SELECT CASE WHEN r.SessionId = @D1 THEN N'D1 - 2/s' ELSE N'D2 - 5/s' END AS Profile,
           r.Id AS RegistrationId, r.SessionId, r.CreatedAtUtc, r.UpdatedAtUtc
    FROM [ConferenceProFlowRegistration].[dbo].[Registrations] r
    WHERE r.SessionId IN (@D1, @D2) AND r.Status IN (1, 2)
), OutboxPublished AS (
    SELECT TRY_CONVERT(uniqueidentifier, JSON_VALUE(o.Payload, '$.registrationId')) AS RegistrationId,
           MIN(o.PublishedAtUtc) AS PublishedAtUtc
    FROM [ConferenceProFlowRegistration].[dbo].[OutboxMessages] o
    WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(o.Payload, '$.sessionId')) IN (@D1, @D2)
    GROUP BY TRY_CONVERT(uniqueidentifier, JSON_VALUE(o.Payload, '$.registrationId'))
), Inbox AS (
    SELECT i.RegistrationId,
           MIN(i.ReceivedAtUtc) AS ReceivedAtUtc,
           MIN(i.ProcessedAtUtc) AS ProcessedAtUtc
    FROM [ConferenceProFlowAllocation].[dbo].[InboxMessages] i
    WHERE i.SessionId IN (@D1, @D2)
    GROUP BY i.RegistrationId
), AnalyticsPublished AS (
    SELECT a.RegistrationId, MIN(a.PublishedAtUtc) AS PublishedAtUtc
    FROM [ConferenceProFlowRegistration].[dbo].[AnalyticsOutboxMessages] a
    WHERE a.RegistrationId IN (SELECT RegistrationId FROM Reg)
    GROUP BY a.RegistrationId
), Combined AS (
    SELECT r.Profile, r.CreatedAtUtc, r.UpdatedAtUtc,
           o.PublishedAtUtc AS OutboxPublishedAtUtc,
           i.ReceivedAtUtc AS InboxReceivedAtUtc,
           i.ProcessedAtUtc AS InboxProcessedAtUtc,
           a.PublishedAtUtc AS AnalyticsPublishedAtUtc
    FROM Reg r
    LEFT JOIN OutboxPublished o ON o.RegistrationId = r.RegistrationId
    LEFT JOIN Inbox i ON i.RegistrationId = r.RegistrationId
    LEFT JOIN AnalyticsPublished a ON a.RegistrationId = r.RegistrationId
), Durations AS (
    SELECT c.Profile, v.Stage, CAST(DATEDIFF_BIG(millisecond, v.StartTime, v.EndTime) AS float) AS DurationMs
    FROM Combined c
    CROSS APPLY (VALUES
      (N'01 Create -> RabbitMQ outbox published', c.CreatedAtUtc, c.OutboxPublishedAtUtc),
      (N'02 Create -> Allocation inbox received', c.CreatedAtUtc, c.InboxReceivedAtUtc),
      (N'03 Allocation inbox receive -> processed', c.InboxReceivedAtUtc, c.InboxProcessedAtUtc),
      (N'04 Allocation inbox processed -> finalized', c.InboxProcessedAtUtc, c.UpdatedAtUtc),
      (N'05 Registration create -> finalized', c.CreatedAtUtc, c.UpdatedAtUtc),
      (N'06 Finalized -> Kafka analytics published', c.UpdatedAtUtc, c.AnalyticsPublishedAtUtc)
    ) v(Stage, StartTime, EndTime)
    WHERE v.StartTime IS NOT NULL AND v.EndTime IS NOT NULL AND v.EndTime >= v.StartTime
), StageStatistics AS (
    SELECT Profile, Stage,
           COUNT(*) OVER (PARTITION BY Profile, Stage) AS Samples,
           AVG(DurationMs) OVER (PARTITION BY Profile, Stage) AS MeanMs,
           PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY DurationMs) OVER (PARTITION BY Profile, Stage) AS P50Ms,
           PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY DurationMs) OVER (PARTITION BY Profile, Stage) AS P95Ms,
           MAX(DurationMs) OVER (PARTITION BY Profile, Stage) AS MaxMs
    FROM Durations
)
SELECT Profile, Stage, MAX(Samples) AS Samples,
       CAST(MAX(MeanMs) AS decimal(18,2)) AS MeanMs,
       CAST(MAX(P50Ms) AS decimal(18,2)) AS P50Ms,
       CAST(MAX(P95Ms) AS decimal(18,2)) AS P95Ms,
       CAST(MAX(MaxMs) AS decimal(18,2)) AS MaxMs
FROM StageStatistics
GROUP BY Profile, Stage
ORDER BY Stage, Profile;

-- Interpretation: timestamps come from different transactions and services.
-- Missing/negative stage samples must be reported, not silently turned into zero.
-- The Analytics post-finalization stage is NOT part of business finalization latency.
