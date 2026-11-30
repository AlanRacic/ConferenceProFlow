-- M4.4E1 - READ-ONLY SQL comparison of two existing test sessions.
-- Visual Studio 2026 -> View -> SQL Server Object Explorer -> LOCAL server -> New Query.
-- Uses fully qualified table names on the same SQL Server instance. No writes or temp tables.
-- Set the actual GUIDs from D1 (2/s) and D2 (5/s), not examples.
SET NOCOUNT ON;
DECLARE @D1SessionText nvarchar(36) = N'PASTE-D1-EXISTING-SESSION-GUID-HERE';
DECLARE @D2SessionText nvarchar(36) = N'PASTE-D2-EXISTING-SESSION-GUID-HERE';
DECLARE @D1Session uniqueidentifier = TRY_CONVERT(uniqueidentifier, @D1SessionText);
DECLARE @D2Session uniqueidentifier = TRY_CONVERT(uniqueidentifier, @D2SessionText);
IF @D1Session IS NULL OR @D2Session IS NULL OR @D1Session = @D2Session
    THROW 51091, 'Specify two different real D1 and D2 SessionIds.', 1;

-- Result 1 - Session-scoped business truth across Registration, Allocation, Analytics.
;WITH Runs AS (
    SELECT N'D1 - 2/s' AS Profile, @D1Session AS SessionId
    UNION ALL SELECT N'D2 - 5/s', @D2Session
), RegistrationCounts AS (
    SELECT x.Profile, x.SessionId,
           COUNT(r.Id) AS RegistrationTotal,
           COALESCE(SUM(CASE WHEN r.Status = 0 THEN 1 ELSE 0 END), 0) AS Pending,
           COALESCE(SUM(CASE WHEN r.Status = 1 THEN 1 ELSE 0 END), 0) AS Confirmed,
           COALESCE(SUM(CASE WHEN r.Status = 2 THEN 1 ELSE 0 END), 0) AS Rejected
    FROM Runs x
    LEFT JOIN [ConferenceProFlowRegistration].[dbo].[Registrations] r ON r.SessionId = x.SessionId
    GROUP BY x.Profile, x.SessionId
)
SELECT r.Profile, r.RegistrationTotal, r.Pending, r.Confirmed, r.Rejected,
       inv.Capacity, inv.ReservedCount,
       CASE WHEN inv.Capacity IS NULL THEN N'CHECK - inventory missing'
            WHEN inv.ReservedCount > inv.Capacity OR inv.ReservedCount < 0 THEN N'FAIL - oversell/invariant'
            WHEN inv.ReservedCount <> r.Confirmed THEN N'CHECK - reserved differs'
            ELSE N'PASS' END AS AllocationInvariant,
       a.ConfirmedCount AS AnalyticsConfirmed,
       a.RejectedCount AS AnalyticsRejected,
       (SELECT COUNT(*) FROM [ConferenceProFlowAnalytics].[dbo].[ProcessedAnalyticsEvents] e
        WHERE e.SessionId = r.SessionId) AS AnalyticsProcessedEvents
FROM RegistrationCounts r
LEFT JOIN [ConferenceProFlowAllocation].[dbo].[SessionInventories] inv ON inv.SessionId = r.SessionId
LEFT JOIN [ConferenceProFlowAnalytics].[dbo].[SessionRegistrationStats] a ON a.SessionId = r.SessionId
ORDER BY r.Profile;

-- Result 2 - Session-specific SQL finalization latency (ms).
-- Same definition for both: Registration.CreatedAtUtc -> UpdatedAtUtc for final status.
;WITH Runs AS (
    SELECT N'D1 - 2/s' AS Profile, @D1Session AS SessionId
    UNION ALL SELECT N'D2 - 5/s', @D2Session
), Durations AS (
    SELECT x.Profile,
           CAST(DATEDIFF_BIG(millisecond, r.CreatedAtUtc, r.UpdatedAtUtc) AS float) AS DurationMs
    FROM Runs x
    JOIN [ConferenceProFlowRegistration].[dbo].[Registrations] r ON r.SessionId = x.SessionId
    WHERE r.Status IN (1, 2) AND r.UpdatedAtUtc IS NOT NULL AND r.UpdatedAtUtc >= r.CreatedAtUtc
), Stats AS (
    SELECT Profile,
           COUNT(*) OVER (PARTITION BY Profile) AS FinalizedSamples,
           AVG(DurationMs) OVER (PARTITION BY Profile) AS MeanMs,
           PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY DurationMs) OVER (PARTITION BY Profile) AS P50Ms,
           PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY DurationMs) OVER (PARTITION BY Profile) AS P95Ms,
           PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY DurationMs) OVER (PARTITION BY Profile) AS P99Ms,
           MAX(DurationMs) OVER (PARTITION BY Profile) AS MaxMs
    FROM Durations
)
SELECT Profile, MAX(FinalizedSamples) AS FinalizedSamples,
       CAST(MAX(MeanMs) AS decimal(18,2)) AS MeanMs,
       CAST(MAX(P50Ms) AS decimal(18,2)) AS P50Ms,
       CAST(MAX(P95Ms) AS decimal(18,2)) AS P95Ms,
       CAST(MAX(P99Ms) AS decimal(18,2)) AS P99Ms,
       CAST(MAX(MaxMs) AS decimal(18,2)) AS MaxMs
FROM Stats
GROUP BY Profile
ORDER BY Profile;

-- Note: A missing D2 row in Result 2 means no valid finalized duration rows were found.
-- For complete Outbox pipeline checks use the existing M4_4_D2_LOAD_CHECKS.sql.
