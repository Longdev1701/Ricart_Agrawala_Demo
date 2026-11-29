param(
  [string]$RunId = "local-001",
  [ValidateSet("RA_OFF", "STRICT_RA", "FD_LEASE")]
  [string]$FaultMode = "STRICT_RA",
  [string]$InternalToken = "local-dev-secret",
  [string]$DatabaseUrl = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema",
  [switch]$Docker,
  [switch]$Release,
  [switch]$Rebuild
)

$ErrorActionPreference = "Stop"
if ($Docker -and -not $PSBoundParameters.ContainsKey("DatabaseUrl")) {
  $DatabaseUrl = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5433/cinema"
}
if (Test-Path "$env:USERPROFILE\.cargo\bin") {
  $env:PATH = "$env:USERPROFILE\.cargo\bin;$env:PATH"
}
$root = Split-Path -Parent $PSScriptRoot
$profile = if ($Release) { "release" } else { "debug" }
$binDir = Join-Path $root "target\$profile"
$monBin = Join-Path $binDir "monitor.exe"
$nodeBin = Join-Path $binDir "node.exe"

# Warn clearly if frontend dist folders have not been built yet (#77)
foreach ($dist in @("frontend\monitor\dist\index.html", "frontend\booking\dist\index.html")) {
  if (-not (Test-Path (Join-Path $root $dist))) {
    Write-Host "[CANH BAO] Chua co $dist — hay chay 'npm ci && npm run build' trong frontend/booking va frontend/monitor!" -ForegroundColor Yellow
  }
}

if ($Rebuild -or -not (Test-Path $monBin) -or -not (Test-Path $nodeBin)) {
  Write-Host "Building workspace ($profile) from $root..." -ForegroundColor Cyan
  Push-Location $root
  try {
    if ($Release) { cargo build --release --workspace } else { cargo build --workspace }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
  } finally {
    Pop-Location
  }
}

$allPeers = (1..4 | ForEach-Object { "$_@127.0.0.1:$(8080 + $_)" }) -join ","
$procs = @()

# Detect real LAN IPv4 address(es) so other laptops can open directly in browser
$lanIps = @()
try {
  $lanIps = Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue |
    Where-Object {
      $_.IPAddress -notlike "127.*" -and
      $_.IPAddress -notlike "169.254.*" -and
      $_.InterfaceAlias -notmatch "vEthernet|WSL|Loopback|VirtualBox|VMware|Tailscale" -and
      $_.PrefixOrigin -ne "WellKnown"
    } |
    Select-Object -ExpandProperty IPAddress -Unique
} catch {}
if (-not $lanIps -or $lanIps.Count -eq 0) {
  $lanIps = @("127.0.0.1")
}
$primaryIp = $lanIps[0]

# Bug #60: Restrict Windows Firewall rule strictly to Private profile & LocalSubnet (5432 stays closed!)
$fwRuleName = "Distributed Cinema LAN Web (8081-8084, 8090)"
$hasFwRule = $null -ne (Get-NetFirewallRule -DisplayName $fwRuleName -ErrorAction SilentlyContinue)
if (-not $hasFwRule) {
  $isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
  if ($isAdmin) {
    New-NetFirewallRule -DisplayName $fwRuleName -Direction Inbound -Protocol TCP -LocalPort 8081-8084,8090 -Profile Private -RemoteAddress LocalSubnet -Action Allow | Out-Null
    Write-Host "Da tu dong mo Windows Firewall (Private + LocalSubnet) cho cong 8081-8084, 8090." -ForegroundColor Green
  } else {
    Write-Host "`n[LUU Y FIREWALL] De laptop khac trong LAN truy cap, chay 1 lan bang PowerShell Administrator:" -ForegroundColor Yellow
    Write-Host "  New-NetFirewallRule -DisplayName '$fwRuleName' -Direction Inbound -Protocol TCP -LocalPort 8081-8084,8090 -Profile Private -RemoteAddress LocalSubnet -Action Allow`n" -ForegroundColor White
  }
}

try {
  Write-Host "Starting Laptop 5 Monitor + Storage Gateway on http://0.0.0.0:8090 (DB: $DatabaseUrl)..." -ForegroundColor Magenta
  $monEnv = @{
    BIND_ADDR = "0.0.0.0:8090"
    RUN_ID = $RunId
    PEERS = $allPeers
    INTERNAL_TOKEN = $InternalToken
    DATABASE_URL = $DatabaseUrl
    DB_MAX_CONNECTIONS = "15"
    DEMO_RESET_ENABLED = "true"
    TEST_MODE = "true"
    STATIC_DIR = (Join-Path $root "frontend\monitor\dist")
    TELEMETRY_DIR = (Join-Path $root "logs")
    RUST_LOG = "info"
  }
  $monPsi = New-Object System.Diagnostics.ProcessStartInfo
  $monPsi.FileName = $monBin
  $monPsi.WorkingDirectory = $root
  $monPsi.UseShellExecute = $false
  foreach ($k in $monEnv.Keys) { $monPsi.Environment[$k] = $monEnv[$k] }
  $monProc = [System.Diagnostics.Process]::Start($monPsi)
  $procs += $monProc

  Start-Sleep -Seconds 2
  # Bug #77: Check whether Monitor crashed immediately on startup!
  if ($monProc.HasExited) {
    throw "Monitor process exited immediately with code $($monProc.ExitCode)! Check DATABASE_URL / port 8090."
  }

  for ($i = 1; $i -le 4; $i++) {
    $port = 8080 + $i
    $peers = (1..4 | Where-Object { $_ -ne $i } | ForEach-Object { "$_@127.0.0.1:$(8080 + $_)" }) -join ","
    Write-Host "Starting Booking Node $i on http://0.0.0.0:$port..." -ForegroundColor Cyan
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $nodeBin
    $psi.WorkingDirectory = $root
    $psi.UseShellExecute = $false
    $psi.Environment["NODE_ID"] = "$i"
    $psi.Environment["BIND_ADDR"] = "0.0.0.0:$port"
    $psi.Environment["RUN_ID"] = $RunId
    $psi.Environment["PEERS"] = $peers
    $psi.Environment["MONITOR_URL"] = "http://127.0.0.1:8090"
    $psi.Environment["INTERNAL_TOKEN"] = $InternalToken
    $psi.Environment["FAULT_MODE"] = $FaultMode
    $psi.Environment["DEMO_FAULT_CONTROLS"] = "true"
    $psi.Environment["TEST_MODE"] = "true"
    $psi.Environment["STATIC_DIR"] = (Join-Path $root "frontend\booking\dist")
    $psi.Environment["RUST_LOG"] = "info"
    $procs += [System.Diagnostics.Process]::Start($psi)
  }

  Write-Host "`nAll 5 services started (4 Nodes + 1 Monitor)!" -ForegroundColor Green
  Write-Host "  Monitor (:8090): http://127.0.0.1:8090  (LAN: http://${primaryIp}:8090)" -ForegroundColor Yellow
  Write-Host "  Node 1..4:       http://${primaryIp}:8081 .. 8084" -ForegroundColor Cyan
  Write-Host "Press Ctrl+C to stop all 5 processes." -ForegroundColor Gray
  while ($true) { Start-Sleep -Seconds 1 }
} finally {
  Write-Host "`nStopping all local cluster processes..." -ForegroundColor Yellow
  foreach ($p in $procs) {
    try {
      if ($p -and -not $p.HasExited) { $p.Kill() }
    } catch {}
  }
}
