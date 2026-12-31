# Orbit failure test: runs a clean job, then the same job with failures, and compares.
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$port = 7123
$blocks = 150
$env:ORBIT_TOKEN = [guid]::NewGuid().ToString('N')
$headers = @{ Authorization = "Bearer $env:ORBIT_TOKEN" }
$db = Join-Path $env:TEMP "orbit-test-$([guid]::NewGuid().ToString('N')).db"
$wasm = 'target\wasm32-unknown-unknown\release\orbit_montecarlo.wasm'
$procs = @()
$results = [ordered]@{}

cargo build --release -p orbit-montecarlo --target wasm32-unknown-unknown
if ($LASTEXITCODE -ne 0) { throw 'wasm build failed' }
cargo build --release -p orbit-coordinator -p orbit-worker
if ($LASTEXITCODE -ne 0) { throw 'build failed' }

function Start-Server {
    $p = Start-Process 'target\release\orbit-coordinator.exe' -PassThru -WindowStyle Hidden `
        -ArgumentList "--db `"$db`" --wasm $wasm --listen 127.0.0.1:$port"
    $script:procs += $p
    foreach ($i in 1..50) {
        Start-Sleep -Milliseconds 200
        if ($p.HasExited) { throw 'server exited at start-up' }
        try { (New-Object Net.Sockets.TcpClient('127.0.0.1', $port)).Close(); return $p } catch { }
    }
    throw 'server did not start'
}

function Start-Worker($name, $pause) {
    $p = Start-Process 'target\release\orbit-worker.exe' -PassThru -WindowStyle Hidden `
        -ArgumentList "--server http://127.0.0.1:$port --name $name --pause-ms $pause"
    $script:procs += $p
    return $p
}

function New-Job {
    (Invoke-RestMethod "http://127.0.0.1:$port/jobs" -Method Post -Headers $headers `
        -ContentType 'application/json' -Body "{`"seed`":1,`"blocks`":$blocks}").job_id
}

function Get-Job1($id) { Invoke-RestMethod "http://127.0.0.1:$port/jobs/$id" -Headers $headers }

function Wait-Job($id, $seconds) {
    $end = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $end) {
        $job = Get-Job1 $id
        Write-Host "  job $id $($job.status): $($job.committed_tasks)/$($job.total_tasks)"
        if ($job.status -eq 'SUCCEEDED') { return $job }
        Start-Sleep -Seconds 3
    }
    throw "job $id did not finish in $seconds s"
}

# Presses Ctrl+C in the worker's own hidden console, from a helper process.
function Send-CtrlC($target) {
    $code = @'
$k = Add-Type -Name K -Namespace W -PassThru -MemberDefinition '
[DllImport("kernel32.dll")] public static extern bool FreeConsole();
[DllImport("kernel32.dll")] public static extern bool AttachConsole(uint p);
[DllImport("kernel32.dll")] public static extern bool SetConsoleCtrlHandler(System.IntPtr h, bool add);
[DllImport("kernel32.dll")] public static extern bool GenerateConsoleCtrlEvent(uint e, uint g);'
$null = $k::FreeConsole()
if (-not $k::AttachConsole(TARGET)) { exit 1 }
$null = $k::SetConsoleCtrlHandler([IntPtr]::Zero, $true)
$null = $k::GenerateConsoleCtrlEvent(0, 0)
Start-Sleep -Milliseconds 200
'@.Replace('TARGET', "$target")
    $enc = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($code))
    Start-Process powershell -ArgumentList "-NoProfile -EncodedCommand $enc" -WindowStyle Hidden -Wait
}

try {
    $server = Start-Server

    Write-Host "`n1. Clean run"
    $clean = 'w1', 'w2', 'w3' | ForEach-Object { Start-Worker $_ 0 }
    $first = Wait-Job (New-Job) 120
    $clean | Stop-Process -Force

    Write-Host "`n2. Run with failures"
    $w1 = Start-Worker 'a1' 500
    $w2 = Start-Worker 'a2' 500
    $w3 = Start-Worker 'a3' 500
    $id = New-Job
    Start-Sleep -Seconds 3

    $results['Worker killed while running'] = -not $w1.HasExited
    Stop-Process -Id $w1.Id -Force

    Send-CtrlC $w2.Id
    $results['Stop button exits quickly'] = $w2.WaitForExit(2000)

    $before = Get-Job1 $id
    $results['Server killed mid-job'] = $before.committed_tasks -lt $blocks
    Stop-Process -Id $server.Id -Force
    Start-Sleep -Seconds 5
    $server = Start-Server

    $second = Wait-Job $id 240
    $results['Third worker survived the restart'] = -not $w3.HasExited
    $results['Same answer despite failures'] = $second.hits -eq $first.hits

    Write-Host "`nClean hits: $($first.hits)   With failures: $($second.hits)"
}
finally {
    $procs | Where-Object { -not $_.HasExited } | Stop-Process -Force
    Start-Sleep -Seconds 1
    Remove-Item "$db*" -ErrorAction SilentlyContinue
}

Write-Host ''
foreach ($k in $results.Keys) {
    if ($results[$k]) { Write-Host "PASS  $k" -ForegroundColor Green }
    else { Write-Host "FAIL  $k" -ForegroundColor Red }
}
