[CmdletBinding()]
param(
    [string]$Repository = (Split-Path -Parent $PSScriptRoot),
    [string]$Baseline = 'b8c4ede',
    [ValidateRange(1, 20)][int]$Repetitions = 3,
    [string]$WorkDir = (Join-Path $env:TEMP ('ciacco-bridge-ola2-bench-' + [Guid]::NewGuid().ToString('N'))),
    [ValidateSet('baseline','candidate')][string[]]$Variants = @('baseline','candidate'),
    [switch]$SkipBuild,
    [switch]$WorkerTrial
)
$ErrorActionPreference = 'Stop'
$Repository = (Resolve-Path -LiteralPath $Repository).Path
$WorkDir = [IO.Path]::GetFullPath($WorkDir)
if (-not $WorkDir.StartsWith([IO.Path]::GetFullPath($env:TEMP).TrimEnd('\') + '\', [StringComparison]::OrdinalIgnoreCase)) {
    throw 'WorkDir must be inside TEMP; no source staging in the repository.'
}
New-Item -ItemType Directory -Path $WorkDir -Force | Out-Null
$fixture = Join-Path $PSScriptRoot 'ola2_fixture.rs'
$utf8 = [Text.UTF8Encoding]::new($false)
$envNames = @('CARGO_TARGET_DIR','CARGO_PROFILE_RELEASE_STRIP','TOKIO_WORKER_THREADS','HTTP_PROXY','HTTPS_PROXY','ALL_PROXY','NO_PROXY','YTM_NO_WARMUP','YTM_BRIDGE_DISABLE_YT_DLP','YTM_BRIDGE_CACHE_DIR','YTM_BRIDGE_TOKEN_DIR','CIACCO_BENCH_RUN_DIR')
$oldEnv = @{}
foreach ($name in $envNames) { $oldEnv[$name] = [Environment]::GetEnvironmentVariable($name,'Process') }
try {
    # Safety belt: all non-loopback HTTP is routed to a local closed proxy.
    # Fixture state and URLs are synthetic, with no environment/profile reads.
    $probe = [Net.Sockets.TcpClient]::new()
    try {
        try { $probe.ConnectAsync('127.0.0.1',1).Wait(500) | Out-Null } catch [AggregateException] { }
        if ($probe.Connected) { throw 'Port 1 is occupied; refusing to run with a potentially forwarding proxy.' }
    } finally { $probe.Dispose() }
    $env:HTTP_PROXY = 'http://127.0.0.1:1'
    $env:HTTPS_PROXY = $env:HTTP_PROXY
    $env:ALL_PROXY = $env:HTTP_PROXY
    $env:NO_PROXY = '127.0.0.1,localhost,::1'
    $env:YTM_NO_WARMUP = '1'
    $env:YTM_BRIDGE_DISABLE_YT_DLP = '1'
    $env:YTM_BRIDGE_CACHE_DIR = Join-Path $WorkDir 'isolated-cache'
    $env:YTM_BRIDGE_TOKEN_DIR = Join-Path $WorkDir 'isolated-credentials'
    # Reuse compiled dependencies; never run this concurrently with Cargo gates.
    $env:CARGO_TARGET_DIR = Join-Path $Repository 'target'
    # Separate symbol stripping from performance instrumentation. Preserve the
    # baseline Cargo profile defaults without overriding them via environment.
    Remove-Item Env:CARGO_PROFILE_RELEASE_STRIP -ErrorAction SilentlyContinue

    function Stage-Source([string]$label) {
        $stage = Join-Path $WorkDir "$label-source"
        if (Test-Path -LiteralPath $stage) { throw "Source stage already exists: $stage" }
        if ($label -eq 'baseline') {
            $zip = Join-Path $WorkDir 'baseline-src.zip'
            & git -C $Repository archive --format=zip "--output=$zip" $Baseline -- Cargo.toml Cargo.lock src plugin/manifest.json
            if ($LASTEXITCODE -ne 0) { throw 'git archive failed' }
            Expand-Archive -LiteralPath $zip -DestinationPath $stage
        } else {
            New-Item -ItemType Directory -Path $stage,(Join-Path $stage 'plugin') | Out-Null
            # Explicit allowlist: no profiles, target, cookies, credentials, or Git worktree.
            Copy-Item -LiteralPath (Join-Path $Repository 'src') -Destination $stage -Recurse
            Copy-Item -LiteralPath (Join-Path $Repository 'Cargo.toml'),(Join-Path $Repository 'Cargo.lock') -Destination $stage
            Copy-Item -LiteralPath (Join-Path $Repository 'plugin\manifest.json') -Destination (Join-Path $stage 'plugin')
        }
        $manifest = Join-Path $stage 'Cargo.toml'
        # Remove only the new release symbol-strip setting in the private copy;
        # never modify the product manifest, and reuse baseline dependencies.
        $manifestText = [IO.File]::ReadAllText($manifest)
        $manifestText = [regex]::Replace($manifestText, '(?m)^strip\s*=\s*"symbols"[ \t]*\r?\n?', '')
        [IO.File]::WriteAllText($manifest,$manifestText,$utf8)
        $main = Join-Path $stage 'src\main.rs'
        # Private test helper only: no optional executable discovery and no
        # request to a real provider (all RustyPipe traffic hits closed loopback).
        $mainText = [IO.File]::ReadAllText($main)
        $helper = '(?s)(\.storage_dir\(cache_dir\.join\("rp"\)\)\s*\.no_reporter\(\))\s*\.build\(\)'
        if ([regex]::Matches($mainText,$helper).Count -ne 1) { throw 'Expected one common test_app_state fixture builder' }
        $mainText = [regex]::Replace($mainText,$helper,'$1.no_botguard().build_with_client(reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:1").unwrap()))')
        [IO.File]::WriteAllText($main,$mainText,$utf8)
        Copy-Item -LiteralPath $fixture -Destination (Join-Path $stage 'src\ola2_fixture.rs')
        [IO.File]::AppendAllText($main, "`n#[cfg(all(test, windows))]`nmod ola2_fixture;`n", $utf8)
        return $stage
    }

    function Build-Fixture([string]$label) {
        $stage = Stage-Source $label
        $stdout = Join-Path $WorkDir "$label-build.jsonl"
        $stderr = Join-Path $WorkDir "$label-build.stderr.log"
        $clock = [Diagnostics.Stopwatch]::StartNew()
        $process = Start-Process -FilePath 'cargo' -ArgumentList @('test','--release','--locked','--no-run','--message-format=json-render-diagnostics') -WorkingDirectory $stage -RedirectStandardOutput $stdout -RedirectStandardError $stderr -WindowStyle Hidden -PassThru -Wait
        $clock.Stop()
        if ($process.ExitCode -ne 0) { Get-Content -LiteralPath $stderr -Tail 30 | Write-Host; throw "$label build failed ($($process.ExitCode)); JSON and stderr under $WorkDir" }
        $artifact = Get-Content -LiteralPath $stdout | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object { $_.reason -eq 'compiler-artifact' -and $_.target.name -eq 'ciacco-ytm-bridge' -and $_.profile.test -and $_.executable } | Select-Object -Last 1
        if (-not $artifact) { throw "Missing test artifact for $label" }
        Copy-Item -LiteralPath $artifact.executable -Destination (Join-Path $WorkDir "$label-fixture.exe")
        Write-Host "$label fixture build: $([Math]::Round($clock.Elapsed.TotalSeconds,2))s"
    }

    if (-not $SkipBuild) { foreach ($label in $Variants) { Build-Fixture $label } }
    $results = @()
    for ($round=1; $round -le $Repetitions; $round++) {
        $labels = if ($round % 2 -eq 1) { @('baseline','candidate') } else { @('candidate','baseline') }
        $labels = @($labels | Where-Object { $Variants -contains $_ })
        $workerOptions = if (-not $WorkerTrial) { @('default') } elseif ($round % 2 -eq 1) { @('default','4') } else { @('4','default') }
        foreach ($workers in $workerOptions) {
            if ($workers -eq 'default') { Remove-Item Env:TOKIO_WORKER_THREADS -ErrorAction SilentlyContinue } else { $env:TOKIO_WORKER_THREADS = $workers }
            foreach ($label in $labels) {
                $exe = Join-Path $WorkDir "$label-fixture.exe"
                $stdout = Join-Path $WorkDir "$label-$workers-$round.stdout.log"
                $stderr = Join-Path $WorkDir "$label-$workers-$round.stderr.log"
                $env:CIACCO_BENCH_RUN_DIR = Join-Path $WorkDir ('fixture-run-' + [Guid]::NewGuid().ToString('N'))
                $process = Start-Process -FilePath $exe -ArgumentList @('--exact','ola2_fixture::release_fixture','--ignored','--nocapture','--test-threads=1') -WorkingDirectory $WorkDir -RedirectStandardOutput $stdout -RedirectStandardError $stderr -WindowStyle Hidden -PassThru
                if (-not $process.WaitForExit(90000)) { Stop-Process -Id $process.Id; throw "$label benchmark exceeded 90s" }
                if ($process.ExitCode -ne 0) { Get-Content -LiteralPath $stdout,$stderr -Tail 20 | Write-Host; throw "$label fixture failed ($($process.ExitCode))" }
                $record = Get-Content -LiteralPath $stdout | Where-Object { $_ -match 'OLA2_FIXTURE ' } | Select-Object -Last 1
                if (-not $record) { throw "Missing fixture record: $stdout" }
                $row = ($record -replace '^.*?OLA2_FIXTURE ','') | ConvertFrom-Json
                $row | Add-Member -NotePropertyName variant -NotePropertyValue $label
                $row | Add-Member -NotePropertyName round -NotePropertyValue $round
                $row | Add-Member -NotePropertyName workerMode -NotePropertyValue $workers
                $results += $row
                Write-Host "$label round $round ($workers, actual=$($row.workers)): home=$($row.homeWarm.p50Ms)ms search=$($row.searchWarm.p50Ms)ms range-seek=$($row.rangeSeekBatch.p50Ms)ms private idle=$($row.idle.privateBytes)"
            }
        }
    }
    $resultsFile = Join-Path $WorkDir ('results-' + ($Variants -join '-') + '.json')
    [IO.File]::WriteAllText($resultsFile, ($results | ConvertTo-Json -Depth 12), $utf8)
    Write-Host "Results: $resultsFile"
} finally {
    foreach ($name in $envNames) { [Environment]::SetEnvironmentVariable($name,$oldEnv[$name],'Process') }
}
