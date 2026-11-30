-- M4.4B1 — ONLY intentional manual SQL write for a fresh test session.
-- Visual Studio SQL Server Object Explorer -> local ConferenceProFlowAllocation -> New Query.
-- Never use a production or shared database. Never delete/reset historical data.
USE [ConferenceProFlowAllocation];
GO
SET NOCOUNT ON;

DECLARE @SessionIdText nvarchar(36) = N'PASTE-FRESH-SESSION-GUID-HERE';
DECLARE @SessionId uniqueidentifier = TRY_CONVERT(uniqueidentifier, @SessionIdText);
DECLARE @Capacity int = 3;

IF DB_NAME() <> N'ConferenceProFlowAllocation'
    THROW 51000, 'Wrong database. Open ConferenceProFlowAllocation on LOCAL SQL Server.', 1;
IF @SessionId IS NULL
    THROW 51001, 'Replace placeholder with the NEW session id returned by HTTP 02.', 1;
IF @Capacity <> 3
    THROW 51002, 'This bounded smoke scenario requires Capacity = 3.', 1;
IF EXISTS (SELECT 1 FROM dbo.SessionInventories WHERE SessionId = @SessionId)
    THROW 51003, 'An inventory already exists for this session; create a fresh session.', 1;

INSERT INTO dbo.SessionInventories (SessionId, Capacity, ReservedCount, CreatedAtUtc)
VALUES (@SessionId, @Capacity, 0, TODATETIMEOFFSET(SYSUTCDATETIME(), '+00:00'));

SELECT SessionId, Capacity, ReservedCount, CreatedAtUtc
FROM dbo.SessionInventories WHERE SessionId = @SessionId;
-- Expected: one new row; Capacity = 3; ReservedCount = 0.
