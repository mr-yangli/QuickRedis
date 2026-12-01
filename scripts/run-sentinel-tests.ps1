# One-key local master/replica/sentinel topology + SentinelTests / MasterReplicaTests run.
# Usage: ./scripts/run-sentinel-tests.ps1 [-RedisDir D:\Redis] [-MasterPort 6379] [-ReplicaPort 6380] [-SentinelPort 26379] [-Stop]
# Requires a running master on -MasterPort (the Windows "Redis" service usually provides it; starting that
# service needs elevation, or run redis-server.exe directly). Data/logs live in .scratch/replica and
# .scratch/sentinel (gitignored). Nodes stay up after the run; -Stop shuts the replica and sentinel down.
# NOTE: keep this file ASCII-only -- Windows PowerShell 5.1 reads BOM-less .ps1 as ANSI.
param(
    [string]$RedisDir = 'D:\Redis',
    [int]$MasterPort = 6379,
    [int]$ReplicaPort = 6380,
    [int]$SentinelPort = 26379,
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
    foreach ($p in @($ReplicaPort, $SentinelPort)) {
        if (Test-Port $p) { & $cli -p $p SHUTDOWN NOSAVE 2>$null }
    }
    Write-Host 'replica and sentinel stopped'
    exit 0
}

if (-not (Test-Port $MasterPort)) {
    throw "master not reachable on 127.0.0.1:$MasterPort -- start the Redis service (needs elevation) or run redis-server.exe directly"
}

$utf8 = New-Object System.Text.UTF8Encoding($false)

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
