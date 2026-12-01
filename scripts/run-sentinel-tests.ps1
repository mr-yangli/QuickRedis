# One-key local master/replica/sentinel topology + SentinelTests / MasterReplicaTests run.
# Usage: ./scripts/run-sentinel-tests.ps1 [-RedisDir D:\Redis] [-MasterPort 6379] [-ReplicaPort 6380] [-SentinelPort 26379] [-Drill] [-Stop]
# Requires a running master on -MasterPort (the Windows "Redis" service usually provides it; starting that
# service needs elevation, or run redis-server.exe directly). Data/logs live in .scratch/replica and
# .scratch/sentinel (gitignored). Nodes stay up after the run; -Stop shuts the replica and sentinel down.
# -Drill additionally starts TWO throwaway master/replica/sentinel groups on their own ports (6391/6392 +
# 26391, 6395/6396 + 26395) and runs only SentinelFailoverTests: those tests kill a master, which must never
# touch the shared 6379 target other books depend on.
# NOTE: keep this file ASCII-only -- Windows PowerShell 5.1 reads BOM-less .ps1 as ANSI.
param(
    [string]$RedisDir = 'D:\Redis',
    [int]$MasterPort = 6379,
    [int]$ReplicaPort = 6380,
    [int]$SentinelPort = 26379,
    [switch]$Drill,
    [switch]$Stop
)

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$server = Join-Path $RedisDir 'redis-server.exe'
$cli = Join-Path $RedisDir 'redis-cli.exe'
if (-not (Test-Path $server)) { throw "redis-server not found: $server (use -RedisDir)" }
if (-not (Test-Path $cli)) { throw "redis-cli not found: $cli" }

function Test-Port([int]$Port) {
    try {
        $c = New-Object System.Net.Sockets.TcpClient
        $c.Connect('127.0.0.1', $Port)
        $c.Close()
        return $true
    } catch { return $false }
}

if ($Stop) {
    foreach ($p in @($ReplicaPort, $SentinelPort, 6391, 6392, 26391, 6395, 6396, 26395)) {
        if (Test-Port $p) { & $cli -p $p SHUTDOWN NOSAVE 2>$null }
    }
    Write-Host 'replica, sentinel and drill nodes stopped'
    exit 0
}

if (-not (Test-Port $MasterPort)) {
    throw "master not reachable on 127.0.0.1:$MasterPort -- start the Redis service (needs elevation) or run redis-server.exe directly"
}

$utf8 = New-Object System.Text.UTF8Encoding($false)

function Start-DrillGroup([string]$Tag, [string]$Name, [int]$M, [int]$R, [int]$S, [int]$DownAfter) {
    $dir = Join-Path $root ".scratch/drill-$Tag"
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $posix = $dir -replace '\\', '/'
    if (-not (Test-Port $M)) {
        $conf = Join-Path $dir 'master.conf'
        $text = "port $M`nappendonly no`nsave `"`"`ndatabases 16`ndir $posix`nlogfile $posix/master.log`n"
        [IO.File]::WriteAllText($conf, $text, $utf8)
        Start-Process -FilePath $server -ArgumentList 'master.conf' -WorkingDirectory $dir -WindowStyle Hidden
        Write-Host "[$Tag] started master on $M"
    }
    if (-not (Test-Port $R)) {
        $conf = Join-Path $dir 'replica.conf'
        $text = "port $R`nreplicaof 127.0.0.1 $M`nappendonly no`nsave `"`"`ndatabases 16`ndir $posix`nlogfile $posix/replica.log`n"
        [IO.File]::WriteAllText($conf, $text, $utf8)
        Start-Process -FilePath $server -ArgumentList 'replica.conf' -WorkingDirectory $dir -WindowStyle Hidden
        Write-Host "[$Tag] started replica on $R (replicaof 127.0.0.1:$M)"
    }
    if (-not (Test-Port $S)) {
        $conf = Join-Path $dir 'sentinel.conf'
        # short down-after on purpose: this group exists to be failed over, and it is never shared
        # with any other book, so an aggressive detection window is harmless here.
        $text = "port $S`ndir $posix`nlogfile $posix/sentinel.log`nsentinel monitor $Name 127.0.0.1 $M 1`nsentinel down-after-milliseconds $Name $DownAfter`nsentinel failover-timeout $Name 30000`nsentinel parallel-syncs $Name 1`n"
        [IO.File]::WriteAllText($conf, $text, $utf8)
        Start-Process -FilePath $server -ArgumentList @('sentinel.conf', '--sentinel') -WorkingDirectory $dir -WindowStyle Hidden
        Write-Host "[$Tag] started sentinel on $S (monitor $Name 127.0.0.1:$M, down-after $DownAfter ms)"
    }

    for ($i = 0; $i -lt 80; $i++) {
        $addr = & $cli -p $S SENTINEL get-master-addr-by-name $Name 2>$null
        if ($addr -match "$M") { break }
        Start-Sleep -Milliseconds 250
    }
    if (-not ($addr -match "$M")) { throw "[$Tag] sentinel did not resolve $Name, see .scratch/drill-$Tag/sentinel.log" }

    $linked = $false
    for ($i = 0; $i -lt 80; $i++) {
        if ((& $cli -p $R INFO replication 2>$null | Select-String 'master_link_status:up')) { $linked = $true; break }
        Start-Sleep -Milliseconds 250
    }
    if (-not $linked) { throw "[$Tag] replica $R is not attached to $M, see .scratch/drill-$Tag/replica.log" }
    Write-Host "[$Tag] ready: master $M / replica $R / sentinel $S / name $Name"
}

function Stop-DrillNodes([int[]]$Ports) {
    foreach ($p in $Ports) {
        if (Test-Port $p) { & $cli -p $p SHUTDOWN NOSAVE 2>$null }
    }
    Start-Sleep -Milliseconds 400
}

if ($Drill) {
    # One group at a time, torn down right after its test: the Windows redis-server build aborts the whole
    # process when the system commit charge runs out (observed: "Out Of Memory allocating 3267 bytes" with
    # ~1 GB of free commit left), so six extra nodes living simultaneously is not affordable on every box.
    # Single TFM as well: two runner processes would race over the same throwaway group.
    $groups = @(
        @{ Tag = 'a'; Var = 'QUICKREDIS_DRILL_A'; Name = 'qrplan'; M = 6391; R = 6392; S = 26391; Test = 'SentinelFailoverTests.planned_failover_moves_writes_to_the_new_master' },
        @{ Tag = 'b'; Var = 'QUICKREDIS_DRILL_B'; Name = 'qrcrash'; M = 6395; R = 6396; S = 26395; Test = 'SentinelFailoverTests.crash_failover_promotes_replica_and_client_recovers' }
    )

    $code = 0
    Push-Location $root
    try {
        foreach ($g in $groups) {
            Stop-DrillNodes @($g.M, $g.R, $g.S)
            Start-DrillGroup $g.Tag $g.Name $g.M $g.R $g.S 3000
            Set-Item -Path "env:\$($g.Var)" -Value "$($g.S),$($g.Name),$($g.M),$($g.R)"
            dotnet test tests/QuickRedis.Tests/QuickRedis.Tests.csproj -c Debug -f net11.0 --nologo --filter "FullyQualifiedName~$($g.Test)"
            if ($LASTEXITCODE -ne 0) { $code = $LASTEXITCODE }
            Remove-Item "env:$($g.Var)" -ErrorAction SilentlyContinue
            Stop-DrillNodes @($g.M, $g.R, $g.S)
        }
    } finally { Pop-Location }

    Write-Host "DRILL_EXIT=$code"
    exit $code
}

if (-not (Test-Port $ReplicaPort)) {
    $dir = Join-Path $root '.scratch/replica'
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $posix = $dir -replace '\\', '/'
    $conf = Join-Path $dir 'redis.conf'
    $text = "port $ReplicaPort`nreplicaof 127.0.0.1 $MasterPort`nappendonly no`nsave `"`"`ndatabases 16`ndir $posix`nlogfile $posix/server.log`n"
    [IO.File]::WriteAllText($conf, $text, $utf8)
    Start-Process -FilePath $server -ArgumentList 'redis.conf' -WorkingDirectory $dir -WindowStyle Hidden
    Write-Host "started replica on $ReplicaPort (replicaof 127.0.0.1:$MasterPort)"
}

if (-not (Test-Port $SentinelPort)) {
    $dir = Join-Path $root '.scratch/sentinel'
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $posix = $dir -replace '\\', '/'
    $conf = Join-Path $dir 'sentinel.conf'
    # down-after is deliberately large (60 s): a transient master restart during a long test session
    # must not trigger a real failover and silently change which node is master.
    $text = "port $SentinelPort`ndir $posix`nlogfile $posix/sentinel.log`nsentinel monitor mymaster 127.0.0.1 $MasterPort 1`nsentinel down-after-milliseconds mymaster 60000`nsentinel failover-timeout mymaster 180000`nsentinel parallel-syncs mymaster 1`n"
    [IO.File]::WriteAllText($conf, $text, $utf8)
    Start-Process -FilePath $server -ArgumentList @('sentinel.conf', '--sentinel') -WorkingDirectory $dir -WindowStyle Hidden
    Write-Host "started sentinel on $SentinelPort (monitor mymaster 127.0.0.1:$MasterPort)"
}

$ready = $false
for ($i = 0; $i -lt 60; $i++) {
    $addr = & $cli -p $SentinelPort SENTINEL get-master-addr-by-name mymaster 2>$null
    if ($addr -match "$MasterPort") { $ready = $true; break }
    Start-Sleep -Milliseconds 250
}
if (-not $ready) { throw 'sentinel did not resolve mymaster, see .scratch/sentinel/sentinel.log' }

$ready = $false
for ($i = 0; $i -lt 40; $i++) {
    if ((& $cli -p $ReplicaPort INFO replication 2>$null | Select-String 'master_link_status:up')) { $ready = $true; break }
    Start-Sleep -Milliseconds 250
}
if (-not $ready) { throw 'replica is not attached to the master, see .scratch/replica/server.log' }

$env:QUICKREDIS_SENTINEL_NODES = "127.0.0.1:$SentinelPort"
$env:QUICKREDIS_REPLICA_NODES = "127.0.0.1:$ReplicaPort"
$env:QUICKREDIS_SENTINEL_MASTER_TEMPLATE = "127.0.0.1:$MasterPort,defaultDatabase=12,maxPoolSize=8,idleseconds=0"

Push-Location $root
try {
    dotnet test tests/QuickRedis.Tests/QuickRedis.Tests.csproj -c Debug --nologo --filter 'FullyQualifiedName~SentinelTests|FullyQualifiedName~MasterReplicaTests'
    $code = $LASTEXITCODE
} finally { Pop-Location }

Write-Host "SENTINEL_TESTS_EXIT=$code"
exit $code
