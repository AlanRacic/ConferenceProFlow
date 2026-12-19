#requires -Version 7.3
<#
.SYNOPSIS
Checks the local Compose demo. Add -Run to create one session and three registrations.
.DESCRIPTION
Start the local SQL Server, RabbitMQ, Registration API and Allocation Worker first.
See docs/ALLOCATION_E2E_DEMO.md for migrations and flags. Use local demo databases only.
-Run leaves created rows in place, including after a partial failure. POSTs are never retried.
#>
[CmdletBinding()]
param([switch]$Run, [ValidateRange(10,600)][int]$TimeoutSeconds = 90)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$root = (Get-Item $PSScriptRoot).Parent.Parent.FullName
$base = 'https://localhost:7217'
$seed = Get-Content -LiteralPath (Join-Path $root 'docs/ALLOCATION_E2E_SEED.sql') -Raw
if ([regex]::Matches($seed, "N'PASTE-SESSION-GUID-HERE'").Count -ne 1) {
    throw 'Restore the original demo seed placeholder before running.'
}

function Invoke-LocalDocker {
    # Explicit local engine only. Ignore any remote Docker context.
    $socket = if ($IsWindows) { 'npipe:////./pipe/docker_engine' } else { 'unix:///var/run/docker.sock' }
    $output = & docker --host $socket @args
    if ($LASTEXITCODE -ne 0) { throw 'Local Docker command failed. Check Docker Desktop and Compose services.' }
    $output
}

function Find-DemoContainer([string]$Service) {
    $ids = @(Invoke-LocalDocker ps --quiet --filter 'label=com.docker.compose.project=conferenceproflow' --filter "label=com.docker.compose.service=$Service")
    if ($ids.Count -ne 1) { throw "Expected one running local $Service container. See docs/ALLOCATION_E2E_DEMO.md." }
    $ids[0]
}

function Invoke-DemoSql([string]$Query) {
    # Expand the password only inside the SQL container.
    $cmd = 'export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"; exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -l 5 -t 10 -d ConferenceProFlowAllocation -Q "$1"'
    $result = Invoke-LocalDocker exec $sqlId sh -c $cmd sh $Query
    if ($result) { Write-Verbose ($result -join [Environment]::NewLine) }
}

function Invoke-DemoApi([string]$Path, [hashtable]$Data) {
    $options = @{ Uri = "$base/$Path"; MaximumRedirection = 0; TimeoutSec = 10; NoProxy = $true }
    if ($Data) {
        $options.Method = 'Post'
        $options.ContentType = 'application/json'
        $options.Body = $Data | ConvertTo-Json -Compress
    }
    Invoke-RestMethod @options
}

function New-DemoRecord([string]$Path, [hashtable]$Data) {
    $response = Invoke-DemoApi $Path $Data
    $id = [guid]$response.id
    if ($id -eq [guid]::Empty) { throw "Invalid ID from $Path" }
    $id.ToString()
}

$sqlId = Find-DemoContainer 'sqlserver'
$brokerId = Find-DemoContainer 'rabbitmq'
Invoke-LocalDocker exec $brokerId rabbitmq-diagnostics -q check_running | Out-Null
Invoke-DemoSql 'SELECT TOP (0) Id, ConferenceId FROM ConferenceProFlowRegistration.dbo.ConferenceSessions; SELECT TOP (0) SessionId, Capacity, ReservedCount FROM dbo.SessionInventories;'
if ((Invoke-DemoApi 'health') -ne 'Healthy') { throw 'Registration API health check failed.' }
Write-Host 'Preflight OK: SQL tables, RabbitMQ node and Registration API health. Worker processing is checked only during a run.'
if (-not $Run) { return }

$stamp = [guid]::NewGuid().ToString('N').Substring(0,12)
$day = [datetime]::UtcNow.Date.AddDays(30)
$conference = New-DemoRecord 'api/conferences' @{
    name = "Allocation demo $stamp"
    startsAtUtc = $day.AddHours(8).ToString('o')
    endsAtUtc = $day.AddHours(18).ToString('o')
}
$session = New-DemoRecord "api/conferences/$conference/sessions" @{
    title = "Two seats $stamp"
    startsAtUtc = $day.AddHours(10).ToString('o')
    endsAtUtc = $day.AddHours(11).ToString('o')
}
Write-Host "Session: $session"
Invoke-DemoSql "IF NOT EXISTS (SELECT 1 FROM ConferenceProFlowRegistration.dbo.ConferenceSessions WHERE Id='$session' AND ConferenceId='$conference') THROW 51004, 'Session missing from local SQL Server.', 1;"
# sqlcmd -Q expects one batch. Keep the tracked file unchanged.
$batch = $seed.Replace('PASTE-SESSION-GUID-HERE', $session) -replace '(?im)^[ \t]*GO[ \t]*\r?$',''
Invoke-DemoSql $batch
Invoke-DemoSql "IF NOT EXISTS (SELECT 1 FROM dbo.SessionInventories WHERE SessionId='$session' AND Capacity=2 AND ReservedCount=0) THROW 51005, 'Inventory seed failed.', 1;"

$ids = foreach ($person in 'Nora Ellis','Ethan Cole','Maya Chen') {
    $part = New-DemoRecord 'api/participants' @{
        displayName = $person
        email = "$($person.Split(' ')[0]).$stamp@example.com"
    }
    $rid = New-DemoRecord 'api/registrations' @{ participantId = $part; sessionId = $session }
    Write-Host "$person -> $base/api/registrations/$rid"
    $rid
}
if (@($ids | Sort-Object -Unique).Count -ne 3) { throw 'Expected three distinct registrations.' }
$timer = [Diagnostics.Stopwatch]::StartNew()
do {
    $states = foreach ($rid in $ids) {
        $row = Invoke-DemoApi "api/registrations/$rid"
        if ($row.id -ne $rid -or $row.sessionId -ne $session) { throw 'Mismatched registration response.' }
        $row.status
    }
    if ($states -notcontains 'Pending') { break }
    if ($timer.Elapsed.TotalSeconds -ge $TimeoutSeconds) {
        throw "Timed out: $states. Check worker flags and logs. Recheck the printed URLs without resubmitting."
    }
    Start-Sleep -Seconds 2
} while ($true)
if (($states | Sort-Object) -join ',' -ne 'Confirmed,Confirmed,Rejected') { throw "Unexpected results: $states" }
Invoke-DemoSql "IF NOT EXISTS (SELECT 1 FROM dbo.SessionInventories WHERE SessionId='$session' AND Capacity=2 AND ReservedCount=2) THROW 51006, 'Inventory mismatch.', 1;"
Write-Host 'PASS: 2 confirmed, 1 rejected, 0 pending. SQL inventory: 2/2 reserved.' -ForegroundColor Green
