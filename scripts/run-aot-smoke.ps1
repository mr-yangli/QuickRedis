$ErrorActionPreference = 'Stop'
$project = Join-Path $PSScriptRoot '../tests/QuickRedis.Tests.AotSmoke/QuickRedis.Tests.AotSmoke.csproj'
$out = Join-Path $PSScriptRoot '../.aot-smoke-out'

Write-Host "== publish AOT =="
dotnet publish $project -c Release -r win-x64 -o $out
$publishExit = $LASTEXITCODE
Write-Host "PUBLISH_EXIT=$publishExit"
if ($publishExit -ne 0) { exit 2 }

Write-Host "== run native smoke =="
& (Join-Path $out 'QuickRedis.Tests.AotSmoke.exe')
$smokeExit = $LASTEXITCODE
Write-Host "AOT_SMOKE_EXIT=$smokeExit"
exit $smokeExit
