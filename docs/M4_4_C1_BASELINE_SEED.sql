-- M4.4C1 — LOCAL ONLY: one INSERT for the NEW session. Do not reuse any earlier session.
-- Visual Studio > SQL Server Object Explorer > ConferenceProFlowAllocation > New Query.
USE [ConferenceProFlowAllocation];
GO
SET NOCOUNT ON;

DECLARE @SessionIdText nvarchar(36) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
DECLARE @Capacity int = 100;

IF DB_NAME() <> N'ConferenceProFlowAllocation'
    THROW 51000, 'Wrong database. Open ConferenceProFlowAllocation on LOCAL SQL Server.', 1;
IF @SessionId IS NULL
    THROW 51001, 'Replace placeholder with the NEW session id returned by HTTP 02.', 1;
IF @Capacity <> 100
    THROW 51002, 'C1 requires Capacity = 100 (higher than ~60 scheduled arrivals).', 1;
IF EXISTS (SELECT 1 FROM dbo.SessionInventories WHERE SessionId = @SessionId)
    THROW 51003, 'An inventory already exists for this session; create another NEW session.', 1;

INSERT INTO dbo.SessionInventories (SessionId, Capacity, ReservedCount, CreatedAtUtc)
VALUES (@SessionId, @Capacity, 0, TODATETIMEOFFSET(SYSUTCDATETIME(), '+00:00'));

SELECT SessionId, Capacity, ReservedCount, CreatedAtUtc
FROM dbo.SessionInventories WHERE SessionId = @SessionId;
-- Expected: exactly one row, Capacity = 100, ReservedCount = 0.
