param(
  [Parameter(Mandatory=$true)][string]$Ip1,
  [Parameter(Mandatory=$true)][string]$Ip2,
  [Parameter(Mandatory=$true)][string]$Ip3,
  [Parameter(Mandatory=$true)][string]$Ip4,
  [Parameter(Mandatory=$true)][string]$Ip5,
  [string]$RunId = "demo-001",
  [string]$FaultMode = "STRICT_RA",
  [string]$InternalToken = "cinema-lab-token-2026",
  [string]$DatabaseUrl = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema",
  [string]$OutDir = "configs\generated"
)

$ErrorActionPreference = "Stop"
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

$ips = @{ 1 = $Ip1; 2 = $Ip2; 3 = $Ip3; 4 = $Ip4 }

for ($i = 1; $i -le 4; $i++) {
  $peers = (1..4 | Where-Object { $_ -ne $i } | ForEach-Object { "$_@$($ips[$_]):8080" }) -join ","
  $content = @"
NODE_ID=$i
BIND_ADDR=0.0.0.0:8080
RUN_ID=$RunId
PEERS=$peers
MONITOR_URL=http://${Ip5}:8090
INTERNAL_TOKEN=$InternalToken
FAULT_MODE=$FaultMode
SUSPECT_TIMEOUT_MS=3000
LEASE_TTL_MS=5000
CS_MODE=AUTO
CS_HOLD_MS=0
DEMO_FAULT_CONTROLS=true
TEST_MODE=false
STATIC_DIR=frontend/booking/dist
RUST_LOG=info
"@
  Set-Content -Encoding UTF8 -Path (Join-Path $OutDir "node$i.env") -Value $content
}

$allPeers = (1..4 | ForEach-Object { "$_@$($ips[$_]):8080" }) -join ","
$monContent = @"
BIND_ADDR=0.0.0.0:8090
RUN_ID=$RunId
PEERS=$allPeers
INTERNAL_TOKEN=$InternalToken
DATABASE_URL=$DatabaseUrl
DB_MAX_CONNECTIONS=15
STATIC_DIR=frontend/monitor/dist
TELEMETRY_DIR=logs
RUST_LOG=info
"@
Set-Content -Encoding UTF8 -Path (Join-Path $OutDir "monitor.env") -Value $monContent
Write-Host "Generated 5 .env files (node1..node4 + monitor) in $OutDir (copy each file to .env on its laptop; DO NOT commit!)." -ForegroundColor Green
