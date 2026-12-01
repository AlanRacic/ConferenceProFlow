-- M4.5B — LOCAL ONLY: read-only per-session preflight before each measured run.
-- Execute in SQL Server Object Explorer > ConferenceProFlowRegistration > New Query.
-- Use the SAME session ID that will be passed to k6, not a previous run's ID.
SET NOCOUNT ON;

DECLARE @SessionIdText nvarchar(100) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @Rate int = 0;
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);

IF DB_NAME() <> N'ConferenceProFlowRegistration'
    THROW 51100, 'Open the local ConferenceProFlowRegistration database.', 1;
IF LEN(@SessionIdText) <> 36 OR @SessionId IS NULL
    THROW 51101, 'Provide the exact new session GUID from HTTP response 02.', 1;
IF @Rate NOT IN (2, 5)
    THROW 51102, 'Set @Rate to 2 or 5.', 1;

DECLARE @ExpectedCapacity int = CASE @Rate WHEN 2 THEN 250 WHEN 5 THEN 500 END;
DECLARE @RegistrationSessionRows int;
DECLARE @InventoryRows int;
DECLARE @Capacity int;
DECLARE @ReservedCount int;
DECLARE @RegistrationCount int;

SELECT @RegistrationSessionRows = COUNT(*)
FROM [ConferenceProFlowRegistration].[dbo].[ConferenceSessions]
WHERE Id = @SessionId;

SELECT @InventoryRows = COUNT(*), @Capacity = MAX(Capacity), @ReservedCount = MAX(ReservedCount)
FROM [ConferenceProFlowAllocation].[dbo].[SessionInventories]
WHERE SessionId = @SessionId;

SELECT @RegistrationCount = COUNT(*)
FROM [ConferenceProFlowRegistration].[dbo].[Registrations]
WHERE SessionId = @SessionId;

DECLARE @Passed bit = CASE WHEN @RegistrationSessionRows = 1
    AND @InventoryRows = 1 AND @Capacity = @ExpectedCapacity
    AND @ReservedCount = 0 AND @RegistrationCount = 0 THEN 1 ELSE 0 END;

SELECT @SessionId AS SessionId, @Rate AS OfferedIterationsPerSecond,
       @RegistrationSessionRows AS RegistrationSessionRows,
       @InventoryRows AS AllocationInventoryRows,
       @ExpectedCapacity AS ExpectedCapacity, @Capacity AS Capacity,
       @ReservedCount AS ReservedCount, @RegistrationCount AS RegistrationCount,
       CASE @Passed WHEN 1 THEN 'PASS' ELSE 'FAIL' END AS PreflightResult;

IF @Passed = 0
    THROW 51103, 'Preflight failed. Do not start k6. Check session ID and inventory.', 1;
-- PASS verifies local SQL prerequisites only. Also check health, workers, drained
-- backlog, a fresh session never used for a load attempt, and the quiet interval.
-- This is a manual diagnostic gate, not a cross-service runtime dependency.
