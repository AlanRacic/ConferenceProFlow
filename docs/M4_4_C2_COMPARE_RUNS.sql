-- M4.4C2 — READ-ONLY, local comparison of three independent baseline sessions.
-- Replace all three GUID placeholders with real SessionIds. Each run must use a DIFFERENT session.
-- Execute in Visual Studio SQL Server Object Explorer > any DB on the local instance
-- hosting ConferenceProFlowRegistration, ConferenceProFlowAllocation and ConferenceProFlowAnalytics.
-- Never run these cross-database diagnostic queries as application service code.
SET NOCOUNT ON;

DECLARE @Run1Text nvarchar(36) = N'PASTE-RUN-1-SESSION-GUID-HERE';
DECLARE @Run2Text nvarchar(36) = N'PASTE-RUN-2-SESSION-GUID-HERE';
DECLARE @Run3Text nvarchar(36) = N'PASTE-RUN-3-SESSION-GUID-HERE';

DECLARE @Run1 uniqueidentifier = TRY_CONVERT(uniqueidentifier, @Run1Text);
DECLARE @Run2 uniqueidentifier = TRY_CONVERT(uniqueidentifier, @Run2Text);
DECLARE @Run3 uniqueidentifier = TRY_CONVERT(uniqueidentifier, @Run3Text);
IF @Run1 IS NULL OR @Run2 IS NULL OR @Run3 IS NULL
    THROW 51001, 'Replace all three SessionId placeholders with valid GUID values.', 1;
IF @Run1 = @Run2 OR @Run1 = @Run3 OR @Run2 = @Run3
    THROW 51002, 'Each run must use a distinct SessionId.', 1;

DECLARE @Runs TABLE (RunLabel nvarchar(10) NOT NULL PRIMARY KEY,
                     SessionId uniqueidentifier NOT NULL UNIQUE);
INSERT INTO @Runs (RunLabel, SessionId) VALUES
    (N'Run 1', @Run1), (N'Run 2', @Run2), (N'Run 3', @Run3);

-- Result set 1: business correctness and downstream catch-up by run.
-- Compare Total with each run's *actual* k6 accepted count from its terminal output.
SELECT
    runs.RunLabel,
    runs.SessionId,
    registrations.TotalRegistrations,
    registrations.Pending,
    registrations.Confirmed,
    registrations.Rejected,
    inventory.Capacity,
    inventory.ReservedCount,
    stats.ConfirmedCount AS AnalyticsConfirmed,
    stats.RejectedCount AS AnalyticsRejected,
    analyticsEvents.ProcessedEvents,
    CASE
        WHEN registrations.TotalRegistrations > 0
             AND registrations.Pending = 0
             AND registrations.Rejected = 0
             AND registrations.TotalRegistrations = registrations.Confirmed
             AND inventory.Capacity = 100
             AND inventory.ReservedCount = registrations.Confirmed
             AND inventory.ReservedCount <= inventory.Capacity
             AND stats.ConfirmedCount = registrations.Confirmed
             AND stats.RejectedCount = 0
             AND analyticsEvents.ProcessedEvents = registrations.Confirmed
        THEN N'PASS' ELSE N'CHECK'
    END AS EventualConsistency
FROM @Runs AS runs
OUTER APPLY (
    SELECT COUNT(*) AS TotalRegistrations,
           COALESCE(SUM(CASE WHEN r.Status = 0 THEN 1 ELSE 0 END), 0) AS Pending,
           COALESCE(SUM(CASE WHEN r.Status = 1 THEN 1 ELSE 0 END), 0) AS Confirmed,
           COALESCE(SUM(CASE WHEN r.Status = 2 THEN 1 ELSE 0 END), 0) AS Rejected
    FROM [ConferenceProFlowRegistration].[dbo].[Registrations] AS r
    WHERE r.SessionId = runs.SessionId
) AS registrations
OUTER APPLY (
    SELECT TOP (1) i.Capacity, i.ReservedCount
    FROM [ConferenceProFlowAllocation].[dbo].[SessionInventories] AS i
    WHERE i.SessionId = runs.SessionId
) AS inventory
OUTER APPLY (
    SELECT TOP (1) a.ConfirmedCount, a.RejectedCount
    FROM [ConferenceProFlowAnalytics].[dbo].[SessionRegistrationStats] AS a
    WHERE a.SessionId = runs.SessionId
) AS stats
OUTER APPLY (
    SELECT COUNT(*) AS ProcessedEvents
    FROM [ConferenceProFlowAnalytics].[dbo].[ProcessedAnalyticsEvents] AS e
    WHERE e.SessionId = runs.SessionId
) AS analyticsEvents
ORDER BY runs.RunLabel;

-- Result set 2: business finalization latency per run (SQL persisted timestamps).
-- Contains only final statuses with valid timestamps; compare sample count to accepted count.
-- The percentile values are approximate estimates with ~60 samples; not production SLOs.
;WITH Finalized AS (
    SELECT runs.RunLabel,
           CAST(DATEDIFF_BIG(millisecond, r.CreatedAtUtc, r.UpdatedAtUtc) AS float) AS DurationMs
    FROM @Runs AS runs
    JOIN [ConferenceProFlowRegistration].[dbo].[Registrations] AS r
      ON r.SessionId = runs.SessionId
    WHERE r.Status IN (1, 2)
      AND r.UpdatedAtUtc IS NOT NULL
      AND r.UpdatedAtUtc >= r.CreatedAtUtc
), Stats AS (
    SELECT RunLabel,
           COUNT(*) OVER (PARTITION BY RunLabel) AS Samples,
           AVG(DurationMs) OVER (PARTITION BY RunLabel) AS MeanMs,
           PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY DurationMs)
             OVER (PARTITION BY RunLabel) AS P50Ms,
           PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY DurationMs)
             OVER (PARTITION BY RunLabel) AS P95Ms,
           PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY DurationMs)
             OVER (PARTITION BY RunLabel) AS P99Ms,
           MAX(DurationMs) OVER (PARTITION BY RunLabel) AS MaxMs
    FROM Finalized
)
SELECT runs.RunLabel,
       COALESCE(MAX(s.Samples), 0) AS FinalizedSamples,
       CAST(MAX(s.MeanMs) AS decimal(18, 2)) AS MeanMs,
       CAST(MAX(s.P50Ms) AS decimal(18, 2)) AS P50Ms,
       CAST(MAX(s.P95Ms) AS decimal(18, 2)) AS P95Ms,
       CAST(MAX(s.P99Ms) AS decimal(18, 2)) AS P99Ms,
       CAST(MAX(s.MaxMs) AS decimal(18, 2)) AS MaxMs
FROM @Runs AS runs
LEFT JOIN Stats AS s ON s.RunLabel = runs.RunLabel
GROUP BY runs.RunLabel
ORDER BY runs.RunLabel;

-- Interpretation: three runs at the same offered rate show variability, not max throughput.
-- k6 HTTP acceptance times and dropped_iterations are NOT in SQL. Record them separately.
