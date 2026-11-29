param(
  [Parameter(Mandatory=$true)][string]$Ip1,
  [Parameter(Mandatory=$true)][string]$Ip2,
  [Parameter(Mandatory=$true)][string]$Ip3,
  [Parameter(Mandatory=$true)][string]$Ip4,
  [Parameter(Mandatory=$true)][string]$Ip5,
  [string]$RunId = "demo-001",
  [ValidateSet("RA_OFF", "STRICT_RA", "FD_LEASE")]
  [string]$FaultMode = "STRICT_RA",
  [string]$InternalToken = "",
  [string]$DatabaseUrl = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema",
  [switch]$Docker,
  [string]$OutDir = "configs\generated"
)

$ErrorActionPreference = "Stop"

# Validate all 5 IP addresses strictly (#77)
foreach ($pair in @(
  @{ Name = "Ip1"; Val = $Ip1 },
  @{ Name = "Ip2"; Val = $Ip2 },
  @{ Name = "Ip3"; Val = $Ip3 },
  @{ Name = "Ip4"; Val = $Ip4 },
  @{ Name = "Ip5"; Val = $Ip5 }
)) {
  $parsed = $null
  if (-not [System.Net.IPAddress]::TryParse($pair.Val.Trim(), [ref]$parsed)) {
    throw "Invalid IP address for -$($pair.Name): '$($pair.Val)'"
  }
}

if ([string]::IsNullOrWhiteSpace($RunId)) {
  throw "RunId cannot be empty"
}

# Generate a strong random shared lab token if none provided (#65)
if ([string]::IsNullOrWhiteSpace($InternalToken)) {
  $bytes = New-Object byte[] 24
  [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
  $InternalToken = [Convert]::ToBase64String($bytes) -replace '[+/=]', ''
  Write-Host "Generated random INTERNAL_TOKEN for this 5-laptop session." -ForegroundColor Cyan
}

if ($Docker -and -not $PSBoundParameters.ContainsKey("DatabaseUrl")) {
  $DatabaseUrl = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5433/cinema"
}

$root = Split-Path -Parent $PSScriptRoot
$resolvedOutDir = if ([System.IO.Path]::IsPathRooted($OutDir)) { $OutDir } else { Join-Path $root $OutDir }
New-Item -ItemType Directory -Force -Path $resolvedOutDir | Out-Null

$ips = @{ 1 = $Ip1.Trim(); 2 = $Ip2.Trim(); 3 = $Ip3.Trim(); 4 = $Ip4.Trim() }
$ip5Clean = $Ip5.Trim()

for ($i = 1; $i -le 4; $i++) {
  $peers = (1..4 | Where-Object { $_ -ne $i } | ForEach-Object { "$_@$($ips[$_]):8080" }) -join ","
  $content = @"
NODE_ID=$i
BIND_ADDR=0.0.0.0:8080
RUN_ID=$RunId
PEERS=$peers
MONITOR_URL=http://${ip5Clean}:8090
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
  Set-Content -Encoding UTF8 -Path (Join-Path $resolvedOutDir "node$i.env") -Value $content
}

$allPeers = (1..4 | ForEach-Object { "$_@$($ips[$_]):8080" }) -join ","
$monContent = @"
BIND_ADDR=0.0.0.0:8090
RUN_ID=$RunId
PEERS=$allPeers
INTERNAL_TOKEN=$InternalToken
DATABASE_URL=$DatabaseUrl
DB_MAX_CONNECTIONS=15
DEMO_RESET_ENABLED=true
TEST_MODE=false
STATIC_DIR=frontend/monitor/dist
TELEMETRY_DIR=logs
RUST_LOG=info
"@
Set-Content -Encoding UTF8 -Path (Join-Path $resolvedOutDir "monitor.env") -Value $monContent
Write-Host "Generated 5 .env files (node1..node4 + monitor) in $resolvedOutDir (ignored by Git — DO NOT commit!)." -ForegroundColor Green
