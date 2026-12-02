-- LOCAL KUBERNETES ONLY. In SQL Server Object Explorer choose 127.0.0.1,15433
-- and ConferenceProFlowAllocation -> New Query. Do not execute against Compose.
-- One new inventory, no resets, updates or deletes.
SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @SessionIdText nvarchar(100) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
IF DB_NAME() <> N'ConferenceProFlowAllocation'
    THROW 51500, 'Select the Kubernetes Allocation database on the 15433 connection.', 1;
IF LEN(@SessionIdText) <> 36 OR @SessionId IS NULL
    THROW 51501, 'Use the exact new session ID from request 02.', 1;
IF NOT EXISTS (SELECT 1 FROM [ConferenceProFlowRegistration].[dbo].[ConferenceSessions] WHERE Id = @SessionId)
    THROW 51502, 'New Registration session missing on this SQL instance. Verify the tunnel and GUID.', 1;
IF EXISTS (SELECT 1 FROM [ConferenceProFlowRegistration].[dbo].[Registrations] WHERE SessionId = @SessionId)
    THROW 51503, 'Session already used. Create a fresh session.', 1;
IF EXISTS (SELECT 1 FROM dbo.SessionInventories WHERE SessionId = @SessionId)
    THROW 51504, 'Inventory already exists. Do not reseed or reset it.', 1;

INSERT INTO dbo.SessionInventories (SessionId, Capacity, ReservedCount, CreatedAtUtc)
VALUES (@SessionId, 2, 0, TODATETIMEOFFSET(SYSUTCDATETIME(), '+00:00'));

SELECT i.SessionId, i.Capacity, i.ReservedCount,
       CASE WHEN i.Capacity = 2 AND i.ReservedCount = 0
            AND NOT EXISTS (SELECT 1 FROM [ConferenceProFlowRegistration].[dbo].[Registrations] r WHERE r.SessionId = @SessionId)
            THEN 'PASS' ELSE 'FAIL' END AS PreflightResult
FROM dbo.SessionInventories i WHERE i.SessionId = @SessionId;
