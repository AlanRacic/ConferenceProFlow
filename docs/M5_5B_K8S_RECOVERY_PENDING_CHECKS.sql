-- READ ONLY. Execute against 127.0.0.1,15433 / ConferenceProFlowRegistration.
-- M5.5B PENDING: reuse the completed M5.5A session; never repeat POSTs.
SET NOCOUNT ON;
DECLARE @SessionIdText nvarchar(100) = N'PASTE-M5-5A-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
IF DB_NAME() <> N'ConferenceProFlowRegistration'
    THROW 51510, 'Select the Kubernetes Registration database on the 15433 connection.', 1;
IF LEN(@SessionIdText) <> 36 OR @SessionId IS NULL
    THROW 51511, 'Use the exact session ID from M5.5A request 02.', 1;
IF NOT EXISTS (SELECT 1 FROM dbo.ConferenceSessions WHERE Id = @SessionId)
    THROW 51512, 'Session missing on this SQL instance.', 1;

DECLARE @RegistrationIdText nvarchar(100) = N'PASTE-FOURTH-REGISTRATION-GUID-HERE';
DECLARE @RegistrationId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @RegistrationIdText);
IF LEN(@RegistrationIdText) <> 36 OR @RegistrationId IS NULL
    THROW 51513, 'Use the exact fourth registration ID from M5.5B request 02.', 1;
IF NOT EXISTS (SELECT 1 FROM dbo.Registrations WHERE Id = @RegistrationId AND SessionId = @SessionId)
    THROW 51514, 'Fourth registration missing or associated with a different session.', 1;

-- Persisted numeric status: 0 Pending, 1 Confirmed, 2 Rejected.
SELECT Id AS RegistrationId, ParticipantId, Status, CreatedAtUtc, UpdatedAtUtc
FROM dbo.Registrations WHERE SessionId = @SessionId ORDER BY CreatedAtUtc, Id;

-- Compact comparison with explicit expected values. Each row is scoped to the new session.
-- These are separate reads across databases, not a distributed snapshot.
DECLARE @Results TABLE (CheckName nvarchar(80), Expected int, Actual int);
INSERT INTO @Results
SELECT 'Registrations total', 4, COUNT(*) FROM dbo.Registrations WHERE SessionId = @SessionId
UNION ALL SELECT 'Pending', 1, COUNT(*) FROM dbo.Registrations WHERE SessionId = @SessionId AND Status = 0
UNION ALL SELECT 'Confirmed', 2, COUNT(*) FROM dbo.Registrations WHERE SessionId = @SessionId AND Status = 1
UNION ALL SELECT 'Rejected', 1, COUNT(*) FROM dbo.Registrations WHERE SessionId = @SessionId AND Status = 2
UNION ALL SELECT 'Inventory rows', 1, COUNT(*) FROM [ConferenceProFlowAllocation].dbo.SessionInventories WHERE SessionId = @SessionId
UNION ALL SELECT 'Capacity', 2, MAX(Capacity) FROM [ConferenceProFlowAllocation].dbo.SessionInventories WHERE SessionId = @SessionId
UNION ALL SELECT 'Reserved count', 2, MAX(ReservedCount) FROM [ConferenceProFlowAllocation].dbo.SessionInventories WHERE SessionId = @SessionId
UNION ALL SELECT 'Registration outbox total', 4, COUNT(*) FROM dbo.OutboxMessages WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId
UNION ALL SELECT 'Registration outbox published', 4, COUNT(*) FROM dbo.OutboxMessages WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId AND PublishedAtUtc IS NOT NULL
UNION ALL SELECT 'Allocation inbox total', 3, COUNT(*) FROM [ConferenceProFlowAllocation].dbo.InboxMessages WHERE SessionId = @SessionId
UNION ALL SELECT 'Allocation inbox processed', 3, COUNT(*) FROM [ConferenceProFlowAllocation].dbo.InboxMessages WHERE SessionId = @SessionId AND ProcessedAtUtc IS NOT NULL
UNION ALL SELECT 'Allocation decisions', 3, COUNT(*) FROM [ConferenceProFlowAllocation].dbo.Allocations WHERE SessionId = @SessionId
UNION ALL SELECT 'Allocation result outbox total', 3, COUNT(*) FROM [ConferenceProFlowAllocation].dbo.AllocationOutboxMessages WHERE AllocationId IN (SELECT Id FROM [ConferenceProFlowAllocation].dbo.Allocations WHERE SessionId = @SessionId)
UNION ALL SELECT 'Allocation result outbox published', 3, COUNT(*) FROM [ConferenceProFlowAllocation].dbo.AllocationOutboxMessages WHERE PublishedAtUtc IS NOT NULL AND AllocationId IN (SELECT Id FROM [ConferenceProFlowAllocation].dbo.Allocations WHERE SessionId = @SessionId)
UNION ALL SELECT 'Analytics outbox total', 3, COUNT(*) FROM dbo.AnalyticsOutboxMessages WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId
UNION ALL SELECT 'Analytics outbox published', 3, COUNT(*) FROM dbo.AnalyticsOutboxMessages WHERE TRY_CONVERT(uniqueidentifier, JSON_VALUE(Payload, '$.sessionId')) = @SessionId AND PublishedAtUtc IS NOT NULL
UNION ALL SELECT 'Analytics projection rows', 1, COUNT(*) FROM [ConferenceProFlowAnalytics].dbo.SessionRegistrationStats WHERE SessionId = @SessionId
UNION ALL SELECT 'Analytics confirmed', 2, MAX(ConfirmedCount) FROM [ConferenceProFlowAnalytics].dbo.SessionRegistrationStats WHERE SessionId = @SessionId
UNION ALL SELECT 'Analytics rejected', 1, MAX(RejectedCount) FROM [ConferenceProFlowAnalytics].dbo.SessionRegistrationStats WHERE SessionId = @SessionId
UNION ALL SELECT 'Analytics processed events', 3, COUNT(*) FROM [ConferenceProFlowAnalytics].dbo.ProcessedAnalyticsEvents WHERE SessionId = @SessionId
UNION ALL SELECT 'Fourth registration expected status', 1, COUNT(*) FROM dbo.Registrations WHERE Id = @RegistrationId AND SessionId = @SessionId AND Status = 0;

SELECT CheckName, Expected, Actual, CASE WHEN Actual = Expected THEN 'PASS' ELSE 'CHECK' END AS Result
FROM @Results;
SELECT @SessionId AS SessionId, COUNT(*) AS Checks,
       SUM(CASE WHEN Actual = Expected THEN 1 ELSE 0 END) AS Passed,
       CASE WHEN SUM(CASE WHEN Actual = Expected THEN 1 ELSE 0 END) = COUNT(*) THEN 'PASS' ELSE 'CHECK' END AS OverallResult
FROM @Results;
