-- M4.4D1 — LOCAL ONLY: one INSERT for a NEW session, no resets or deletes.
-- Visual Studio > SQL Server Object Explorer > LOCAL ConferenceProFlowAllocation > New Query.
USE [ConferenceProFlowAllocation];
GO
SET NOCOUNT ON;

DECLARE @SessionIdText nvarchar(36) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
DECLARE @Capacity int = 250;

IF DB_NAME() <> N'ConferenceProFlowAllocation'
    THROW 51000, 'Wrong database. Open ConferenceProFlowAllocation on LOCAL SQL Server.', 1;
IF @SessionId IS NULL
    THROW 51001, 'Replace placeholder with the NEW SessionId returned by HTTP request 02.', 1;
IF @Capacity <> 250
    THROW 51002, 'M4.4D1 requires capacity 250 (> ~120 planned arrivals).', 1;
IF EXISTS (SELECT 1 FROM dbo.SessionInventories WHERE SessionId = @SessionId)
    THROW 51003, 'An inventory already exists. Create a NEW session instead of repeating.', 1;

INSERT INTO dbo.SessionInventories (SessionId, Capacity, ReservedCount, CreatedAtUtc)
VALUES (@SessionId, @Capacity, 0, TODATETIMEOFFSET(SYSUTCDATETIME(), '+00:00'));

SELECT SessionId, Capacity, ReservedCount, CreatedAtUtc
FROM dbo.SessionInventories WHERE SessionId = @SessionId;
-- Expected: exactly one row with Capacity = 250 and ReservedCount = 0.
