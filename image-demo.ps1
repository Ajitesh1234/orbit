# Orbit image demo: turns a picture grey on 3 workers, kills one, checks the result.
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$port = 7126
$url = "http://127.0.0.1:$port"
$env:ORBIT_TOKEN = [guid]::NewGuid().ToString('N')
$work = Join-Path $env:TEMP "orbit-image-$([guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Path $work | Out-Null
$rel = 'target\wasm32-unknown-unknown\release'
$module = "$rel\orbit_example_grayscale.wasm"
$cli = 'target\release\orbit-cli.exe'
$procs = @()

cargo build --release --target wasm32-unknown-unknown -p orbit-montecarlo -p orbit-example-grayscale
if ($LASTEXITCODE -ne 0) { throw 'wasm build failed' }
cargo build --release -p orbit-coordinator -p orbit-worker -p orbit-cli
if ($LASTEXITCODE -ne 0) { throw 'build failed' }

function Invoke-Orbit { $out = & $cli @args; if ($LASTEXITCODE -ne 0) { throw "orbit-cli $($args[0]) failed" }; $out }
function Start-Hidden($exe, $arguments) {
    $p = Start-Process $exe -ArgumentList $arguments -PassThru -WindowStyle Hidden
    $script:procs += $p
    $p
}

try {
    $null = Start-Hidden 'target\release\orbit-coordinator.exe' "--db `"$work\c.db`" --wasm $rel\orbit_montecarlo.wasm --listen 127.0.0.1:$port"
    Start-Sleep -Seconds 2
    Invoke-Orbit make-image --out "$work\in.ppm"
    Invoke-Orbit split-image --input "$work\in.ppm" --parts 64 --out "$work\strips"
    $id = (Invoke-Orbit submit --server $url --module $module --inputs "$work\strips" | ConvertFrom-Json).job_id
    $workers = 'a', 'b', 'c' | ForEach-Object {
        Start-Hidden 'target\release\orbit-worker.exe' "--server $url --name $_ --pause-ms 300"
    }
    Start-Sleep -Seconds 2
    $midJob = (Invoke-Orbit status --server $url --job $id | ConvertFrom-Json).status -eq 'RUNNING'
    Stop-Process -Id $workers[0].Id -Force
    Write-Host 'Killed one worker. Waiting (about 30 s for its block to be redone)...'
    $end = (Get-Date).AddSeconds(180)
    do {
        Start-Sleep -Seconds 2
        $job = Invoke-Orbit status --server $url --job $id | ConvertFrom-Json
        if ($job.status -eq 'FAILED' -or (Get-Date) -gt $end) { throw "job is $($job.status)" }
    } until ($job.status -eq 'SUCCEEDED')
    Invoke-Orbit results --server $url --job $id --out "$work\out"
    Invoke-Orbit join-image --inputs "$work\out" --out "$work\grey.pgm"
    Invoke-Orbit run-local --module $module --input "$work\in.ppm" --out "$work\local.pgm"
    $same = (Get-FileHash "$work\grey.pgm").Hash -eq (Get-FileHash "$work\local.pgm").Hash
    Copy-Item "$work\grey.pgm" 'demo-grey.pgm' -Force
    if ($midJob -and $same) { Write-Host 'PASS  Same image as one computer, despite a killed worker' -ForegroundColor Green }
    else { Write-Host "FAIL  killed mid-job: $midJob, identical: $same" -ForegroundColor Red }
}
finally {
    $procs | Where-Object { -not $_.HasExited } | Stop-Process -Force
    Start-Sleep -Seconds 1
    Remove-Item $work -Recurse -Force -ErrorAction SilentlyContinue
}
