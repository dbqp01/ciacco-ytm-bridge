[CmdletBinding()]
param(
    [string]$Repository = (Split-Path -Parent $PSScriptRoot),
    [string]$Baseline = 'bc0d7c9',
    [ValidateRange(3,20)][int]$Repetitions = 3,
    [string]$WorkDir = (Join-Path $env:TEMP ('ciacco-bridge-wave5-' + [Guid]::NewGuid().ToString('N'))),
    [ValidateSet('baseline','candidate')][string[]]$Variants = @('baseline','candidate'),
    [switch]$SkipBuild,
    [switch]$BuildOnly
)
$ErrorActionPreference = 'Stop'
$Repository = (Resolve-Path -LiteralPath $Repository).Path
$TempRoot = (Resolve-Path -LiteralPath $env:TEMP).Path.TrimEnd('\')
$WorkDir = [IO.Path]::GetFullPath($WorkDir)
if (-not $WorkDir.StartsWith($TempRoot + '\',[StringComparison]::OrdinalIgnoreCase)) { throw 'WorkDir must be within TEMP' }
New-Item -ItemType Directory -Path $WorkDir -Force | Out-Null
$fixture = Join-Path $PSScriptRoot 'ola5_fixture.rs'
$utf8 = [Text.UTF8Encoding]::new($false)
$envNames = @('CARGO_TARGET_DIR','CARGO_PROFILE_RELEASE_STRIP','TOKIO_WORKER_THREADS','HTTP_PROXY','HTTPS_PROXY','ALL_PROXY','NO_PROXY','YTM_NO_WARMUP','YTM_BRIDGE_DISABLE_YT_DLP','YTM_BRIDGE_CACHE_DIR','YTM_BRIDGE_TOKEN_DIR','YTM_PUBLIC_DISK_CACHE','CIACCO_BENCH_RUN_DIR')
$oldEnv = @{}
foreach($name in $envNames){$oldEnv[$name]=[Environment]::GetEnvironmentVariable($name,'Process')}
try {
    $probe=[Net.Sockets.TcpClient]::new()
    try {
        try { $probe.ConnectAsync('127.0.0.1',1).Wait(500)|Out-Null } catch [AggregateException] { }
        if($probe.Connected){throw 'Port 1 is occupied; refusing to run with a potentially forwarding proxy.'}
    }finally{$probe.Dispose()}
    $env:HTTP_PROXY='http://127.0.0.1:1'
    $env:HTTPS_PROXY=$env:HTTP_PROXY
    $env:ALL_PROXY=$env:HTTP_PROXY
    $env:NO_PROXY='127.0.0.1,localhost,::1'
    $env:YTM_NO_WARMUP='1'
    $env:YTM_BRIDGE_DISABLE_YT_DLP='1'
    $env:YTM_BRIDGE_CACHE_DIR=Join-Path $WorkDir 'isolated-cache'
    $env:YTM_BRIDGE_TOKEN_DIR=Join-Path $WorkDir 'isolated-credentials'
    $env:YTM_PUBLIC_DISK_CACHE='1'
    $env:CARGO_TARGET_DIR=Join-Path $Repository 'target'
    # Both Wave 5 bases already have the same production Release strip policy.
    Remove-Item Env:CARGO_PROFILE_RELEASE_STRIP -ErrorAction SilentlyContinue
    Remove-Item Env:TOKIO_WORKER_THREADS -ErrorAction SilentlyContinue

    function Stage-Source([string]$label) {
        $stage=Join-Path $WorkDir "$label-source"
        if(Test-Path -LiteralPath $stage){throw "Source stage already exists: $stage"}
        if($label -eq 'baseline') {
            $zip=Join-Path $WorkDir 'baseline-src.zip'
            & git -C $Repository archive --format=zip "--output=$zip" $Baseline -- Cargo.toml Cargo.lock src plugin/manifest.json fixtures/bridge-v1-contract.json
            if($LASTEXITCODE -ne 0){throw 'git archive failed'}
            Expand-Archive -LiteralPath $zip -DestinationPath $stage
        } else {
            New-Item -ItemType Directory -Path $stage,(Join-Path $stage 'plugin'),(Join-Path $stage 'fixtures') | Out-Null
            Copy-Item -LiteralPath (Join-Path $Repository 'src') -Destination $stage -Recurse
            Copy-Item -LiteralPath (Join-Path $Repository 'Cargo.toml'),(Join-Path $Repository 'Cargo.lock') -Destination $stage
            Copy-Item -LiteralPath (Join-Path $Repository 'plugin\manifest.json') -Destination (Join-Path $stage 'plugin')
            Copy-Item -LiteralPath (Join-Path $Repository 'fixtures\bridge-v1-contract.json') -Destination (Join-Path $stage 'fixtures')
        }
        $main=Join-Path $stage 'src\main.rs'
        # Identical private test adapter: disable helper discovery and block all
        # RustyPipe traffic. Only exact synthetic loopback origins are permitted
        # by ola5_fixture's separate reqwest clients.
        $text=[IO.File]::ReadAllText($main)
        $helper='(?s)(\.storage_dir\(cache_dir\.join\("rp"\)\)\s*\.no_reporter\(\))\s*\.build\(\)'
        if([regex]::Matches($text,$helper).Count -ne 1){throw 'Expected one common test_app_state fixture builder'}
        $text=[regex]::Replace($text,$helper,'$1.no_botguard().build_with_client(reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:1").unwrap()))')
        [IO.File]::WriteAllText($main,$text+"`n#[cfg(all(test, windows))]`nmod ola5_fixture;`n",$utf8)
        Copy-Item -LiteralPath $fixture -Destination (Join-Path $stage 'src\ola5_fixture.rs')
        return $stage
    }
    function Build-Fixture([string]$label){
        $stage=Stage-Source $label
        $stdout=Join-Path $WorkDir "$label-build.jsonl";$stderr=Join-Path $WorkDir "$label-build.stderr.log"
        $clock=[Diagnostics.Stopwatch]::StartNew()
        $p=Start-Process -FilePath 'cargo' -ArgumentList @('test','--release','--locked','--no-run','--message-format=json-render-diagnostics') -WorkingDirectory $stage -RedirectStandardOutput $stdout -RedirectStandardError $stderr -WindowStyle Hidden -PassThru -Wait
        $clock.Stop()
        if($p.ExitCode -ne 0){Get-Content -LiteralPath $stderr -Tail 30|Write-Host;throw "$label fixture build failed ($($p.ExitCode)); logs $WorkDir"}
        $artifact=Get-Content -LiteralPath $stdout|ForEach-Object{$_|ConvertFrom-Json}|Where-Object{$_.reason -eq 'compiler-artifact' -and $_.target.name -eq 'ciacco-ytm-bridge' -and $_.profile.test -and $_.executable}|Select-Object -Last 1
        if(-not $artifact){throw "Missing fixture artifact for $label"}
        Copy-Item -LiteralPath $artifact.executable -Destination (Join-Path $WorkDir "$label-fixture.exe")
        Write-Host "$label fixture build $([Math]::Round($clock.Elapsed.TotalSeconds,2))s"
    }
    function Run-Fixture([string]$label,[int]$round,[string]$phase,[string]$test,[string]$prefix){
        $exe=Join-Path $WorkDir "$label-fixture.exe"
        $stdout=Join-Path $WorkDir "$label-$round-$phase.stdout.log";$stderr=Join-Path $WorkDir "$label-$round-$phase.stderr.log"
        $p=Start-Process -FilePath $exe -ArgumentList @('--exact',$test,'--ignored','--nocapture','--test-threads=1') -WorkingDirectory $WorkDir -RedirectStandardOutput $stdout -RedirectStandardError $stderr -WindowStyle Hidden -PassThru
        if(-not $p.WaitForExit(120000)){Stop-Process -Id $p.Id;throw "$label $phase exceeded 120s"}
        if($p.ExitCode -ne 0){Get-Content -LiteralPath $stdout,$stderr -Tail 30|Write-Host;throw "$label $phase failed ($($p.ExitCode))"}
        $record=Get-Content -LiteralPath $stdout|Where-Object{$_ -match $prefix}|Select-Object -Last 1
        if(-not $record){throw "Missing fixture record $stdout"}
        return ($record -replace "^.*?$prefix",'')|ConvertFrom-Json
    }
    function Remove-OwnedRun([string]$path){
        if(-not(Test-Path -LiteralPath $path)){return}
        $resolved=(Resolve-Path -LiteralPath $path).Path;$item=Get-Item -LiteralPath $resolved
        if((Split-Path -Parent $resolved) -ine $WorkDir -or (Split-Path -Leaf $resolved) -notmatch '^fixture-run-[a-f0-9]{32}$' -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)){throw 'Refusing unsafe fixture cleanup'}
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
    if(-not $SkipBuild){foreach($label in $Variants){Build-Fixture $label}}
    if($BuildOnly){return}
    $results=@()
    for($round=1;$round -le $Repetitions;$round++){
        $labels=if($round%2 -eq 1){@('baseline','candidate')}else{@('candidate','baseline')}
        foreach($label in ($labels|Where-Object{$Variants -contains $_})){
            $env:CIACCO_BENCH_RUN_DIR=Join-Path $WorkDir ('fixture-run-'+[Guid]::NewGuid().ToString('N'))
            $seed=Run-Fixture $label $round 'seed' 'ola5_fixture::seed_public_disk' 'OLA5_SEED '
            # New OS process with the same owned cache path; never reuse the
            # seed AppState or its RAM cache for the persistence measurement.
            $run=Run-Fixture $label $round 'restart' 'ola5_fixture::release_fixture' 'OLA5_FIXTURE '
            $results+=[pscustomobject]@{variant=$label;round=$round;seed=$seed;restart=$run}
            Write-Host "$label round $round disk artist/lyrics=$($run.artistDiskHits)/$($run.lyricsDiskHits), RAM=$($run.lyricsRamHits), cold/warm 20ms=$($run.range[1].coldFirst206.p50Ms)/$($run.range[1].warmFirst206.p50Ms), restart private=$($run.restart.privateBytes)"
            Remove-OwnedRun $env:CIACCO_BENCH_RUN_DIR
        }
    }
    $out=Join-Path $WorkDir ('results-'+($Variants -join '-')+'.json')
    [IO.File]::WriteAllText($out,($results|ConvertTo-Json -Depth 20),$utf8)
    Write-Host "Results: $out"
}finally{
    foreach($name in $envNames){[Environment]::SetEnvironmentVariable($name,$oldEnv[$name],'Process')}
}
