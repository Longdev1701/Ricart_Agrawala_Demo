[CmdletBinding(DefaultParameterSetName = "Direct")]
param(
  [Parameter(Mandatory = $true, ParameterSetName = "Direct")][string]$Ip1,
  [Parameter(Mandatory = $true, ParameterSetName = "Direct")][string]$Ip2,
  [Parameter(Mandatory = $true, ParameterSetName = "Direct")][string]$Ip3,
  [Parameter(Mandatory = $true, ParameterSetName = "Direct")][string]$Ip4,
  [Parameter(Mandatory = $true, ParameterSetName = "Direct")][string]$Ip5,
  [Parameter(Mandatory = $true, ParameterSetName = "FromFile")][string]$ConfigFile,
  [string]$RunId = "demo-001",
  [ValidateSet("RA_OFF", "STRICT_RA", "FD_LEASE")]
  [string]$FaultMode = "STRICT_RA",
  [string]$InternalToken = "",
  [string]$DatabaseUrl = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema",
  [switch]$Docker,
  [string]$OutDir = "configs\generated"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot

if ($PSCmdlet.ParameterSetName -eq "FromFile") {
  $resolvedCfg = if (Test-Path -LiteralPath $ConfigFile) {
    $ConfigFile
  } else {
    Join-Path $root $ConfigFile
  }
  if (-not (Test-Path -LiteralPath $resolvedCfg)) {
    throw "Config file not found: '$ConfigFile'"
  }
  $cfgText = [System.IO.File]::ReadAllText($resolvedCfg, [System.Text.Encoding]::UTF8)
  if ($cfgText.Length -gt 0 -and $cfgText[0] -eq [char]0xFEFF) {
    $cfgText = $cfgText.Substring(1)
  }
  $cfg = $cfgText | ConvertFrom-Json
  if (-not $cfg.nodes -or -not $cfg.monitor) {
    throw "Config file must contain 'nodes' (keys '1'..'4') and 'monitor' matching configs/cluster-ips.example.json"
  }
  $Ip1 = [string]$cfg.nodes."1"
  $Ip2 = [string]$cfg.nodes."2"
  $Ip3 = [string]$cfg.nodes."3"
  $Ip4 = [string]$cfg.nodes."4"
  $Ip5 = [string]$cfg.monitor

  if (-not $PSBoundParameters.ContainsKey("RunId") -and -not [string]::IsNullOrWhiteSpace([string]$cfg.run_id)) {
    $RunId = ([string]$cfg.run_id).Trim()
  }
  if (-not $PSBoundParameters.ContainsKey("FaultMode") -and -not [string]::IsNullOrWhiteSpace([string]$cfg.fault_mode)) {
    $cfgMode = ([string]$cfg.fault_mode).Trim()
    if ($cfgMode -notin @("RA_OFF", "STRICT_RA", "FD_LEASE")) {
      throw "Invalid fault_mode in config file: '$cfgMode' (expected RA_OFF, STRICT_RA, or FD_LEASE)"
    }
    $FaultMode = $cfgMode
  }
}

# Validate all 5 IP addresses strictly: IPv4 only, non-0.0.0.0, and no duplicate IPs among Ip1..Ip4
$validatedIps = @{}
$seenNodeIps = New-Object 'System.Collections.Generic.HashSet[string]'
foreach ($pair in @(
  @{ Name = "Ip1"; Val = $Ip1; IsNode = $true },
  @{ Name = "Ip2"; Val = $Ip2; IsNode = $true },
  @{ Name = "Ip3"; Val = $Ip3; IsNode = $true },
  @{ Name = "Ip4"; Val = $Ip4; IsNode = $true },
  @{ Name = "Ip5"; Val = $Ip5; IsNode = $false }
)) {
  if ([string]::IsNullOrWhiteSpace($pair.Val)) {
    throw "Missing IPv4 address for -$($pair.Name)"
  }
  $parsed = $null
  $trimmed = $pair.Val.Trim()
  if (-not [System.Net.IPAddress]::TryParse($trimmed, [ref]$parsed)) {
    throw "Invalid IP address for -$($pair.Name): '$($pair.Val)'"
  }
  if ($parsed.AddressFamily -ne [System.Net.Sockets.AddressFamily]::InterNetwork) {
    throw "Only IPv4 addresses are supported for -$($pair.Name): '$($pair.Val)'"
  }
  if ($parsed.Equals([System.Net.IPAddress]::Any)) {
    throw "Wildcard address 0.0.0.0 is not allowed for -$($pair.Name)"
  }
  $canonical = $parsed.ToString()
  if ($pair.IsNode -and -not $seenNodeIps.Add($canonical)) {
    throw "Duplicate Booking Node IPv4 address detected among Ip1..Ip4: '$canonical' (-$($pair.Name))"
  }
  $validatedIps[$pair.Name] = $canonical
}

if ($seenNodeIps.Contains($validatedIps["Ip5"])) {
  Write-Host "[WARN] Monitor IP5 ($($validatedIps['Ip5'])) matches one of Ip1..Ip4; ensure ports 8080 and 8090 do not conflict." -ForegroundColor Yellow
}

if ([string]::IsNullOrWhiteSpace($RunId)) {
  throw "RunId cannot be empty"
}

# Generate a strong random shared lab token if none provided
if ([string]::IsNullOrWhiteSpace($InternalToken)) {
  $bytes = New-Object byte[] 24
  $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
  try {
    $rng.GetBytes($bytes)
  } finally {
    $rng.Dispose()
  }
  $InternalToken = [Convert]::ToBase64String($bytes) -replace '[+/=]', ''
  Write-Host "Generated random INTERNAL_TOKEN for this 5-laptop session." -ForegroundColor Cyan
}

if ($Docker -and -not $PSBoundParameters.ContainsKey("DatabaseUrl")) {
  $DatabaseUrl = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5433/cinema"
}

$resolvedOutDir = if ([System.IO.Path]::IsPathRooted($OutDir)) { $OutDir } else { Join-Path $root $OutDir }
New-Item -ItemType Directory -Force -Path $resolvedOutDir | Out-Null

$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
$ips = @{
  1 = $validatedIps["Ip1"]
  2 = $validatedIps["Ip2"]
  3 = $validatedIps["Ip3"]
  4 = $validatedIps["Ip4"]
}
$ip5Clean = $validatedIps["Ip5"]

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
  [System.IO.File]::WriteAllText((Join-Path $resolvedOutDir "node$i.env"), $content, $utf8NoBom)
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
[System.IO.File]::WriteAllText((Join-Path $resolvedOutDir "monitor.env"), $monContent, $utf8NoBom)

Write-Host "Generated 5 UTF-8 (no BOM) .env files (node1..node4 + monitor) in $resolvedOutDir (ignored by Git - DO NOT commit!)." -ForegroundColor Green
