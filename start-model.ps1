$ErrorActionPreference = 'Stop'
if (Get-NetTCPConnection -LocalPort 30000 -State Listen -ErrorAction SilentlyContinue) { throw 'Port 30000 is already in use; the model backend may already be running.' }
$taskRoot = $PSScriptRoot
$taskBackend = Join-Path $taskRoot 'data\backend\llama-b12977\llama-server.exe'
$taskModel = Join-Path $taskRoot 'data\models\T-Decision-1-2B-Q4_K_M.gguf'
$taskConfig = docker compose --project-directory $PSScriptRoot config --format json | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Cannot read Compose configuration' }
$taskRunId = $taskConfig.services.decision.environment.RUN_ID
if ($taskRunId -notmatch '^[a-zA-Z0-9_-]+$') { throw 'Invalid RUN_ID' }
$taskReport = Join-Path $taskRoot ("report/" + $taskRunId)
$taskLogs = Join-Path $taskRoot ("data/logs/" + $taskRunId)
New-Item -ItemType Directory -Path $taskReport, $taskLogs -Force | Out-Null
$taskArgs = @('--model', $taskModel, '--alias', 'T-Decision-1-2B-Q4_K_M',
    '--host', '127.0.0.1', '--port', '30000', '--ctx-size', '8192',
    '--batch-size', '8192', '--ubatch-size', '8192', '--parallel', '1',
    '--no-cache-prompt', '--no-context-shift', '--n-gpu-layers', '0', '--threads', '4', '--flash-attn', 'on')
$taskProcess = Start-Process -FilePath $taskBackend -ArgumentList $taskArgs -WindowStyle Hidden -PassThru `
    -RedirectStandardOutput (Join-Path $taskLogs 'model.stdout.log') `
    -RedirectStandardError (Join-Path $taskLogs 'model.stderr.log')
@{pid=$taskProcess.Id; backend='llama.cpp b12977'; model='T-Decision-1-2B-Q4_K_M'; arguments=$taskArgs} | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $taskReport 'backend-process.json') -Encoding utf8
Write-Output "Model backend PID: $($taskProcess.Id)"
