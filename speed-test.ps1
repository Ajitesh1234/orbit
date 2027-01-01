# Orbit speed test: times the same job with 1, 2, 4 ... worker threads.
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$port = 7125
$url = "http://127.0.0.1:$port"
$env:ORBIT_TOKEN = [guid]::NewGuid().ToString('N')
$headers = @{ Authorization = "Bearer $env:ORBIT_TOKEN" }
$db = Join-Path $env:TEMP "orbit-speed-$([guid]::NewGuid().ToString('N')).db"
$wasm = 'target\wasm32-unknown-unknown\release\orbit_montecarlo.wasm'
$blocks = 1000

cargo build --release -p orbit-montecarlo --target wasm32-unknown-unknown
if ($LASTEXITCODE -ne 0) { throw 'wasm build failed' }
cargo build --release -p orbit-coordinator -p orbit-worker
if ($LASTEXITCODE -ne 0) { throw 'build failed' }

$server = Start-Process 'target\release\orbit-coordinator.exe' -PassThru -WindowStyle Hidden `
    -ArgumentList "--db `"$db`" --wasm $wasm --listen 127.0.0.1:$port"
$worker = $null
$rows = @()
try {
    Start-Sleep -Seconds 2
    $cores = [Environment]::ProcessorCount
    foreach ($threads in (@(1, 2, 4, 8, $cores) | Where-Object { $_ -le $cores } | Sort-Object -Unique)) {
        $id = (Invoke-RestMethod "$url/jobs" -Method Post -Headers $headers `
            -ContentType 'application/json' -Body "{`"seed`":1,`"blocks`":$blocks}").job_id
        $clock = [Diagnostics.Stopwatch]::StartNew()
        $worker = Start-Process 'target\release\orbit-worker.exe' -PassThru -WindowStyle Hidden `
            -ArgumentList "--server $url --name t$threads --threads $threads"
        do {
            Start-Sleep -Milliseconds 200
            $job = Invoke-RestMethod "$url/jobs/$id" -Headers $headers
            if ($worker.HasExited -or $clock.Elapsed.TotalSeconds -gt 600) { throw 'run failed' }
        } until ($job.status -eq 'SUCCEEDED')
        $seconds = $clock.Elapsed.TotalSeconds
        Stop-Process -Id $worker.Id -Force
        $rows += [pscustomobject]@{
            Threads = $threads
            Seconds = [math]::Round($seconds, 1)
            BlocksPerSecond = [math]::Round($blocks / $seconds)
            Hits = $job.hits
        }
        Write-Host "  $threads thread(s): $([math]::Round($seconds, 1)) s"
    }
}
finally {
    if ($worker -and -not $worker.HasExited) { Stop-Process -Id $worker.Id -Force }
    Stop-Process -Id $server.Id -Force
    Start-Sleep -Seconds 1
    Remove-Item "$db*" -ErrorAction SilentlyContinue
}
$rows | Format-Table -AutoSize
if (($rows.Hits | Sort-Object -Unique).Count -eq 1) { Write-Host 'PASS  Same answer at every speed' -ForegroundColor Green }
else { Write-Host 'FAIL  Answers differ' -ForegroundColor Red }
