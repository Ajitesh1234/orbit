# Orbit owner-limits test: checks pause when busy, auto resume and the CPU cap.
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$port = 7124
$url = "http://127.0.0.1:$port"
$env:ORBIT_TOKEN = [guid]::NewGuid().ToString('N')
$headers = @{ Authorization = "Bearer $env:ORBIT_TOKEN" }
$db = Join-Path ([IO.Path]::GetTempPath()) "orbit-limits-$([guid]::NewGuid().ToString('N')).db"
$wasm = 'target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm'
$procs = @()
$load = @()
$results = [ordered]@{}
$cores = [Environment]::ProcessorCount

cargo build --release -p orbit-montecarlo --target wasm32-unknown-unknown
if ($LASTEXITCODE -ne 0) { throw 'wasm build failed' }
cargo build --release -p orbit-coordinator -p orbit-worker
if ($LASTEXITCODE -ne 0) { throw 'build failed' }

function Start-Exe($name, $arguments) {
    $options = @{ FilePath = "target/release/$name"; ArgumentList = $arguments; PassThru = $true }
    if ($env:OS -eq 'Windows_NT') { $options.WindowStyle = 'Hidden' }
    else { $options.RedirectStandardOutput = "$db.$name.log" }
    Start-Process @options
}

function Get-Total {
    $total = 0
    $open = 0
    foreach ($job in (Invoke-RestMethod "$url/jobs" -Headers $headers)) {
        $total += $job.committed_tasks
        if ($job.status -ne 'SUCCEEDED') { $open++ }
    }
    # Always keep work waiting, or a pause could not be told from "nothing to do".
    if ($open -eq 0) { New-Job1 }
    return $total
}

function New-Job1 {
    $null = Invoke-RestMethod "$url/jobs" -Method Post -Headers $headers `
        -ContentType 'application/json' -Body '{"seed":1,"blocks":1000}'
}

function Test-Paused {
    foreach ($w in (Invoke-RestMethod "$url/workers" -Headers $headers)) { return [bool]$w.paused }
    return $null
}

function Wait-For($seconds, [scriptblock]$condition) {
    $end = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $end) {
        if (& $condition) { return $true }
        Start-Sleep -Milliseconds 500
    }
    return $false
}

try {
    $server = Start-Exe 'orbit-coordinator' "--db `"$db`" --wasm $wasm --listen 127.0.0.1:$port"
    $procs += $server
    $up = Wait-For 15 { try { (New-Object Net.Sockets.TcpClient('127.0.0.1', $port)).Close(); $true } catch { $false } }
    if (-not $up -or $server.HasExited) { throw 'server did not start' }
    New-Job1
    New-Job1

    $worker = Start-Exe 'orbit-worker' "--server $url --name w1 --max-cpu 30 --pause-when-busy 60"
    $procs += $worker

    Write-Host "`n1. Laptop calm (close heavy programs)"
    $results['Works when the laptop is calm'] = Wait-For 40 { (Get-Total) -ge 5 }

    Write-Host '2. Measuring CPU use for 10 seconds'
    $worker.Refresh()
    $cpu = $worker.TotalProcessorTime.TotalSeconds
    $done = Get-Total
    $clock = [Diagnostics.Stopwatch]::StartNew()
    Start-Sleep -Seconds 10
    $worker.Refresh()
    $share = 100 * ($worker.TotalProcessorTime.TotalSeconds - $cpu) / $clock.Elapsed.TotalSeconds
    Write-Host ("   worker used {0:N0}% of one core (cap 30%)" -f $share)
    $results['CPU stays near the 30% cap'] = ((Get-Total) -gt $done) -and ($share -le 45)

    Write-Host '3. Making the laptop busy (fans may spin)'
    $shell = (Get-Process -Id $PID).Path
    $load = 1..$cores | ForEach-Object {
        $options = @{ FilePath = $shell; ArgumentList = '-NoProfile -Command "while($true){}"'; PassThru = $true }
        if ($env:OS -eq 'Windows_NT') { $options.WindowStyle = 'Hidden' }
        Start-Process @options
    }
    $results['Pauses when the owner is busy'] = Wait-For 40 { Test-Paused }
    Start-Sleep -Seconds 3
    $done = Get-Total
    Start-Sleep -Seconds 6
    $results['Takes no work while paused'] = (Get-Total) -eq $done

    Write-Host '4. Stopping the load'
    $load | Stop-Process -Force
    $load = @()
    $results['Resumes by itself'] = Wait-For 40 { (Get-Total) -gt ($done + 3) }
}
finally {
    @($load) + @($procs) | Where-Object { $_ -and -not $_.HasExited } | Stop-Process -Force
    Start-Sleep -Seconds 1
    Remove-Item "$db*" -ErrorAction SilentlyContinue
}

Write-Host ''
foreach ($k in $results.Keys) {
    if ($results[$k]) { Write-Host "PASS  $k" -ForegroundColor Green }
    else { Write-Host "FAIL  $k" -ForegroundColor Red }
}
