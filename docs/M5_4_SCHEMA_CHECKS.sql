-- Run only against the Kubernetes SQL Server forwarded to 127.0.0.1,15433.
-- Read-only inspection; no data or schema changes.
SELECT name AS DatabaseName, state_desc FROM sys.databases
WHERE name IN (N'ConferenceProFlowRegistration', N'ConferenceProFlowAllocation', N'ConferenceProFlowAnalytics')
ORDER BY name;

IF DB_ID(N'ConferenceProFlowRegistration') IS NULL OR DB_ID(N'ConferenceProFlowAllocation') IS NULL OR DB_ID(N'ConferenceProFlowAnalytics') IS NULL
    THROW 50001, 'One or more Kubernetes application databases are missing.', 1;

SELECT N'Registration' AS ServiceName, name AS TableName FROM ConferenceProFlowRegistration.sys.tables
UNION ALL SELECT N'Allocation', name FROM ConferenceProFlowAllocation.sys.tables
UNION ALL SELECT N'Analytics', name FROM ConferenceProFlowAnalytics.sys.tables
ORDER BY ServiceName, TableName;

SELECT N'Registration' AS ServiceName, MigrationId FROM ConferenceProFlowRegistration.dbo.__EFMigrationsHistory
UNION ALL SELECT N'Allocation', MigrationId FROM ConferenceProFlowAllocation.dbo.__EFMigrationsHistory
UNION ALL SELECT N'Analytics', MigrationId FROM ConferenceProFlowAnalytics.dbo.__EFMigrationsHistory
ORDER BY ServiceName, MigrationId;
