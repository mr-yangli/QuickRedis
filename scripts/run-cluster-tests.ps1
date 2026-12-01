# One-key local 3-master Redis cluster + ClusterTests run.
# Usage: ./scripts/run-cluster-tests.ps1 [-RedisDir D:\Redis] [-Ports 7001,7002,7003] [-Stop]
# Node data/logs live in .scratch/cluster/<port>/ (gitignored). Nodes stay up after the run; -Stop shuts them down.
# NOTE: keep this file ASCII-only -- Windows PowerShell 5.1 reads BOM-less .ps1 as ANSI.
param(
    [string]$RedisDir = 'D:\Redis',
    [int[]]$Ports = @(7001, 7002, 7003),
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
    foreach ($p in $Ports) {
        if (Test-Port $p) { & $cli -p $p SHUTDOWN NOSAVE 2>$null }
    }
    Write-Host 'cluster nodes stopped'
    exit 0
}

$utf8 = New-Object System.Text.UTF8Encoding($false)
foreach ($p in $Ports) {
    $dir = Join-Path $root ".scratch/cluster/$p"
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $conf = Join-Path $dir 'redis.conf'
    if (-not (Test-Path $conf)) {
        $posix = $dir -replace '\\', '/'
        $text = "port $p`ncluster-enabled yes`ncluster-config-file nodes-$p.conf`ncluster-node-timeout 5000`nappendonly no`nsave `"`"`ndatabases 16`ndir $posix`nlogfile $posix/server.log`n"
        [IO.File]::WriteAllText($conf, $text, $utf8)
    }

    if (-not (Test-Port $p)) {
        Start-Process -FilePath $server -ArgumentList 'redis.conf' -WorkingDirectory $dir -WindowStyle Hidden
        Write-Host "started node $p"
    }
}

foreach ($p in $Ports) {
    $ok = $false
    for ($i = 0; $i -lt 40; $i++) {
        if ((& $cli -p $p PING 2>$null) -match 'PONG') { $ok = $true; break }
        Start-Sleep -Milliseconds 250
    }
    if (-not $ok) { throw "node $p not ready, see .scratch/cluster/$p/server.log" }
}

$state = & $cli -p $Ports[0] CLUSTER INFO 2>$null | Select-String 'cluster_state:(\w+)'
if ($state -notmatch 'cluster_state:ok') {
    $nodeArgs = $Ports | ForEach-Object { "127.0.0.1:$_" }
    Write-Host "creating cluster: $($nodeArgs -join ' ')"
    & $cli --cluster create $nodeArgs --cluster-replicas 0 --cluster-yes
    if ($LASTEXITCODE -ne 0) { throw 'cluster create failed' }
}

$env:QUICKREDIS_CLUSTER_NODES = (($Ports | ForEach-Object { "127.0.0.1:$_" }) -join ',')
Write-Host "QUICKREDIS_CLUSTER_NODES=$($env:QUICKREDIS_CLUSTER_NODES)"

Push-Location $root
try {
    dotnet test tests/QuickRedis.Tests/QuickRedis.Tests.csproj -c Debug --nologo --filter 'FullyQualifiedName~ClusterTests'
    $code = $LASTEXITCODE
} finally { Pop-Location }

Write-Host "CLUSTER_TESTS_EXIT=$code"
exit $code
