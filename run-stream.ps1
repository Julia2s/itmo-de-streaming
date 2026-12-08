$ErrorActionPreference = 'Stop'
$taskConfig = docker compose --project-directory $PSScriptRoot config --format json | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Cannot read Compose configuration' }
$taskRunId = $taskConfig.services.decision.environment.RUN_ID
if ($taskRunId -notmatch '^[a-zA-Z0-9_-]+$') { throw 'Invalid RUN_ID' }
$taskReport = Join-Path $PSScriptRoot "report\$taskRunId"
$taskRestarted = $false
$taskPreviousCount = -1
$taskStarted = Get-Date

function Save-KafkaLag([string]$phase) {
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group "decision-$taskRunId" 2>&1 |
        Set-Content -LiteralPath (Join-Path $taskReport "lag-$phase.txt") -Encoding utf8
    if ($LASTEXITCODE -ne 0) { throw 'Kafka lag command failed' }
    docker compose --profile tools run --rm tools observe.py
    if ($LASTEXITCODE -ne 0) { throw 'Metrics query failed' }
}

docker compose up -d sink decision
if ($LASTEXITCODE -ne 0) { throw 'Services failed to start' }
docker compose run --rm producer
if ($LASTEXITCODE -ne 0) { throw 'Producer failed' }

while ($true) {
    $taskWritten = @()
    $taskSinkLog = Join-Path $taskReport 'sink.jsonl'
    if (Test-Path -LiteralPath $taskSinkLog) {
        $taskWritten = @(Get-Content -LiteralPath $taskSinkLog | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object event -eq 'written' | Select-Object -ExpandProperty vacancy_id -Unique)
    }
    $taskCount = $taskWritten.Count
    $taskCountChanged = $taskCount -ne $taskPreviousCount
    if ($taskCountChanged) {
        Write-Output "Iceberg answers: $taskCount / 150"
        $taskPreviousCount = $taskCount
    }
    if (-not $taskRestarted -and $taskCount -ge 75) {
        if ($taskCount -gt 80) { throw 'Missed the planned interruption window' }
        Save-KafkaLag 'before-stop'
        docker compose kill -s SIGKILL decision
        if ($LASTEXITCODE -ne 0) { throw 'Decision kill failed' }
        $taskStopped = [DateTimeOffset]::UtcNow
        Save-KafkaLag 'stopped'
        $taskMetrics = (Get-Content -LiteralPath (Join-Path $taskReport 'metrics.jsonl') -Tail 1) | ConvertFrom-Json
        $taskExpectedOffset = $taskMetrics.committed_offset
        for ($taskWait = 0; $taskWait -lt 24; $taskWait++) {
            Start-Sleep -Seconds 5
            if ($taskWait -eq 11) { Write-Output 'Decision remains stopped; 60 seconds elapsed.' }
        }
        Save-KafkaLag 'pause-end'
        docker compose start decision
        if ($LASTEXITCODE -ne 0) { throw 'Decision restart failed' }
        $taskResumed = [DateTimeOffset]::UtcNow
        @{run_id=$taskRunId; stopped_at=$taskStopped.ToString('o'); restarted_at=$taskResumed.ToString('o');
          pause_seconds=($taskResumed-$taskStopped).TotalSeconds; iceberg_rows_at_stop=$taskMetrics.iceberg_rows;
          expected_resume_offset=$taskExpectedOffset; signal='SIGKILL'; group="decision-$taskRunId"} |
            ConvertTo-Json | Set-Content -LiteralPath (Join-Path $taskReport 'restart.json') -Encoding utf8
        $taskRestarted = $true
        Write-Output "Decision restarted; expected input offset: $taskExpectedOffset"
        Save-KafkaLag 'after-restart'
    }
    if ($taskCount -ge 150) { break }
    if (((Get-Date)-$taskStarted).TotalHours -gt 3) { throw 'Run exceeded 3 hours; inspect service logs' }
    $taskStates = docker compose ps --all --format json | ForEach-Object { $_ | ConvertFrom-Json }
    if (@($taskStates | Where-Object { $_.Service -in @('sink','decision') -and $_.State -eq 'exited' }).Count) {
        throw 'A pipeline service exited; inspect docker compose logs'
    }
    if ($taskCountChanged -and $taskCount % 10 -eq 0) { Save-KafkaLag "progress-$taskCount" }
    Start-Sleep -Seconds 2
}
if (-not $taskRestarted) { throw 'Restart experiment was not executed' }
Save-KafkaLag 'finished'
docker compose --profile tools run --rm tools check.py
if ($LASTEXITCODE -ne 0) { throw 'Integrity check failed' }

