param(
  [string]$MonitorUrl = "http://127.0.0.1:8090",
  [string[]]$NodeUrls = @(),
  [string]$ConfigFile = "",
  [string]$InternalToken = "",
  [switch]$AutoDiscover,
  [int]$TimeoutSec = 8
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$defaultNodeUrls = @(
  "http://127.0.0.1:8081",
  "http://127.0.0.1:8082",
  "http://127.0.0.1:8083",
  "http://127.0.0.1:8084"
)

function Normalize-BaseUrl([string]$Raw, [int]$DefaultPort) {
  $trimmed = $Raw.Trim().TrimEnd('/')
  if ($trimmed -notmatch '^https?://') {
    if ($trimmed -match ':\d+$') {
      $trimmed = "http://$trimmed"
    } else {
      $trimmed = "http://${trimmed}:${DefaultPort}"
    }
  }
  return $trimmed
}

function Read-EnvValue([string]$FilePath, [string]$Key) {
  if (-not (Test-Path -LiteralPath $FilePath)) { return $null }
  $raw = [System.IO.File]::ReadAllText($FilePath, [System.Text.Encoding]::UTF8)
  if ($raw.Length -gt 0 -and $raw[0] -eq [char]0xFEFF) {
    $raw = $raw.Substring(1)
  }
  $pattern = '^\s*' + [regex]::Escape($Key) + '\s*=\s*(.*)$'
  foreach ($line in ($raw -split "`r?`n")) {
    $trimmedLine = $line.Trim()
    if ([string]::IsNullOrWhiteSpace($trimmedLine) -or $trimmedLine.StartsWith("#")) { continue }
    if ($trimmedLine -match $pattern) {
      $val = $Matches[1].Trim()
      if (($val.StartsWith('"') -and $val.EndsWith('"') -and $val.Length -ge 2) -or
          ($val.StartsWith("'") -and $val.EndsWith("'") -and $val.Length -ge 2)) {
        $val = $val.Substring(1, $val.Length - 2)
      }
      return $val
    }
  }
  return $null
}

function Get-WebErrorInfo($ErrorRecord) {
  $statusCode = $null
  $body = $null
  $resp = $null
  if ($ErrorRecord -and $ErrorRecord.Exception) {
    $resp = $ErrorRecord.Exception.Response
  }
  if ($resp) {
    try { $statusCode = [int]$resp.StatusCode } catch {}
    try {
      $stream = $resp.GetResponseStream()
      if ($stream) {
        if ($stream.CanSeek) { $stream.Position = 0 }
        $reader = New-Object System.IO.StreamReader($stream, [System.Text.Encoding]::UTF8)
        try {
          $body = $reader.ReadToEnd()
        } finally {
          $reader.Dispose()
          $stream.Dispose()
        }
      }
    } catch {}
  }
  if ([string]::IsNullOrWhiteSpace($body) -and $ErrorRecord -and $ErrorRecord.ErrorDetails) {
    $body = $ErrorRecord.ErrorDetails.Message
  }
  return [PSCustomObject]@{
    StatusCode = $statusCode
    Body       = $body
  }
}

# Load optional -ConfigFile (matching configs/cluster-ips.example.json)
if (-not [string]::IsNullOrWhiteSpace($ConfigFile)) {
  $resolvedCfg = if (Test-Path -LiteralPath $ConfigFile) {
    $ConfigFile
  } else {
    Join-Path $root $ConfigFile
  }
  if (-not (Test-Path -LiteralPath $resolvedCfg)) {
    Write-Host "[FAIL] Config file not found: $ConfigFile" -ForegroundColor Red
    exit 1
  }
  $cfgText = [System.IO.File]::ReadAllText($resolvedCfg, [System.Text.Encoding]::UTF8)
  if ($cfgText.Length -gt 0 -and $cfgText[0] -eq [char]0xFEFF) {
    $cfgText = $cfgText.Substring(1)
  }
  $cfg = $cfgText | ConvertFrom-Json
  if (-not $PSBoundParameters.ContainsKey("MonitorUrl") -and $cfg.monitor) {
    $MonitorUrl = Normalize-BaseUrl ([string]$cfg.monitor) 8090
  }
  if (-not $PSBoundParameters.ContainsKey("NodeUrls") -and $cfg.nodes) {
    $fromCfg = @()
    foreach ($id in 1..4) {
      $prop = $cfg.nodes.PSObject.Properties["$id"]
      if ($prop -and -not [string]::IsNullOrWhiteSpace([string]$prop.Value)) {
        $fromCfg += (Normalize-BaseUrl ([string]$prop.Value) 8080)
      }
    }
    if ($fromCfg.Count -gt 0) {
      $NodeUrls = $fromCfg
    }
  }
}

$MonitorUrl = Normalize-BaseUrl $MonitorUrl 8090

# Resolve INTERNAL_TOKEN: explicit param -> env var -> root .env -> zero-config default
$resolvedToken = $InternalToken
if ([string]::IsNullOrWhiteSpace($resolvedToken) -and -not [string]::IsNullOrWhiteSpace($env:INTERNAL_TOKEN)) {
  $resolvedToken = $env:INTERNAL_TOKEN.Trim()
}
if ([string]::IsNullOrWhiteSpace($resolvedToken)) {
  $envToken = Read-EnvValue (Join-Path $root ".env") "INTERNAL_TOKEN"
  if (-not [string]::IsNullOrWhiteSpace($envToken)) {
    $resolvedToken = $envToken.Trim()
  }
}
if ([string]::IsNullOrWhiteSpace($resolvedToken)) {
  $resolvedToken = "local-dev-secret"
}

$hasFailure = $false
$expectedRunId = $null

Write-Host "=== Checking Monitor ($MonitorUrl/health) ===" -ForegroundColor Cyan
try {
  $m = Invoke-RestMethod -Uri "$MonitorUrl/health" -TimeoutSec $TimeoutSec
  $expectedRunId = $m.run_id
  if ($m.db_ready -eq $true) {
    Write-Host ("  Monitor OK: run_id={0}, db_ready={1}, ingest={2}" -f $m.run_id, $m.db_ready, $m.ingest_enabled) -ForegroundColor Green
  } else {
    Write-Host ("  Monitor DEGRADED (PostgreSQL DOWN): run_id={0}, db_ready={1}, ingest={2}" -f $m.run_id, $m.db_ready, $m.ingest_enabled) -ForegroundColor Red
    $hasFailure = $true
  }
} catch {
  $errInfo = Get-WebErrorInfo $_
  $parsed503 = $null
  if ($errInfo.StatusCode -eq 503 -and -not [string]::IsNullOrWhiteSpace($errInfo.Body)) {
    try { $parsed503 = $errInfo.Body | ConvertFrom-Json } catch {}
  }
  if ($parsed503) {
    $expectedRunId = $parsed503.run_id
    Write-Host ("  Monitor DEGRADED (PostgreSQL DOWN, HTTP 503): run_id={0}, db_ready={1}, ingest={2}" -f $parsed503.run_id, $parsed503.db_ready, $parsed503.ingest_enabled) -ForegroundColor Red
  } elseif ($errInfo.StatusCode) {
    Write-Host ("  Monitor FAILED (HTTP {0}): {1}" -f $errInfo.StatusCode, $_.Exception.Message) -ForegroundColor Red
  } else {
    Write-Host "  Monitor FAILED: $($_.Exception.Message)" -ForegroundColor Red
  }
  $hasFailure = $true
}

# Resolve NodeUrls (optional -AutoDiscover defaults to true when neither -NodeUrls nor -ConfigFile is provided)
$shouldAutoDiscover = if ($PSBoundParameters.ContainsKey("AutoDiscover")) {
  [bool]$AutoDiscover
} else {
  (-not $PSBoundParameters.ContainsKey("NodeUrls")) -and ([string]::IsNullOrWhiteSpace($ConfigFile))
}

if ($shouldAutoDiscover) {
  $discovered = @()
  try {
    $info = Invoke-RestMethod -Uri "$MonitorUrl/api/cluster/info" -TimeoutSec $TimeoutSec
    if ($info -and $info.registered_nodes) {
      foreach ($id in 1..4) {
        $prop = $info.registered_nodes.PSObject.Properties["$id"]
        if ($prop -and -not [string]::IsNullOrWhiteSpace([string]$prop.Value)) {
          $discovered += (Normalize-BaseUrl ([string]$prop.Value) 8080)
        }
      }
    }
    if ($discovered.Count -gt 0) {
      $NodeUrls = $discovered
      Write-Host ("  Auto-discovered {0}/4 node URL(s) from {1}/api/cluster/info" -f $discovered.Count, $MonitorUrl) -ForegroundColor DarkCyan
    } else {
      $NodeUrls = $defaultNodeUrls
      Write-Host "  Monitor returned 0 registered nodes; falling back to 127.0.0.1:8081..8084" -ForegroundColor Yellow
    }
  } catch {
    $NodeUrls = $defaultNodeUrls
    Write-Host "  Auto-discover via /api/cluster/info failed; falling back to 127.0.0.1:8081..8084" -ForegroundColor Yellow
  }
} elseif ($NodeUrls.Count -eq 0) {
  $NodeUrls = $defaultNodeUrls
}

$NodeUrls = @($NodeUrls | ForEach-Object { Normalize-BaseUrl $_ 8080 })

Write-Host "`n=== Checking 4 Booking Nodes ===" -ForegroundColor Cyan
$seenNodeIds = New-Object 'System.Collections.Generic.HashSet[int]'
$observedModes = New-Object 'System.Collections.Generic.HashSet[string]'

foreach ($u in $NodeUrls) {
  try {
    $h = Invoke-RestMethod -Uri "$u/health" -TimeoutSec $TimeoutSec
    $nid = [int]$h.node_id
    $validId = ($nid -ge 1) -and ($nid -le 4)
    $uniqueId = $validId -and $seenNodeIds.Add($nid)
    $storageOk = ($h.storage_reachable -eq $true)
    $runMatch = (-not $expectedRunId) -or ($h.run_id -eq $expectedRunId)
    $syncedOk = ($h.is_synced -eq $true)
    $faultOk = ($h.active_fault -eq "NONE")

    if (-not [string]::IsNullOrWhiteSpace([string]$h.fault_mode)) {
      [void]$observedModes.Add([string]$h.fault_mode)
    }

    $ok = $uniqueId -and $storageOk -and $runMatch -and $syncedOk -and $faultOk
    $color = if ($ok) { "Green" } else { "Red" }
    Write-Host ("  Node {0} ({1}): run_id={2} (match={3}) | mode={4} | epoch={5} | synced={6} | storage_ok={7} | fault={8}" -f `
      $h.node_id, $u, $h.run_id, $runMatch, $h.fault_mode, $h.epoch, $h.is_synced, $h.storage_reachable, $h.active_fault) -ForegroundColor $color

    if (-not $validId) {
      Write-Host ("    -> Invalid node_id={0} (expected 1..4)" -f $nid) -ForegroundColor Red
    } elseif (-not $uniqueId) {
      Write-Host ("    -> Duplicate node_id={0} reported by multiple URLs!" -f $nid) -ForegroundColor Red
    }
    if (-not $syncedOk) {
      Write-Host "    -> Node is not synced (is_synced=false)" -ForegroundColor Red
    }
    if (-not $faultOk) {
      Write-Host ("    -> Active fault detected: {0} (expected NONE)" -f $h.active_fault) -ForegroundColor Red
    }
    if (-not $ok) { $hasFailure = $true }
  } catch {
    Write-Host ("  {0} FAILED: {1}" -f $u, $_.Exception.Message) -ForegroundColor Red
    $hasFailure = $true
  }
}

if ($observedModes.Count -gt 1) {
  $modeList = ($observedModes | Sort-Object) -join ", "
  Write-Host ("  [ERROR] Inconsistent fault_mode across nodes: {0}" -f $modeList) -ForegroundColor Red
  $hasFailure = $true
}

$missingIds = @(1..4 | Where-Object { -not $seenNodeIds.Contains($_) })
if ($seenNodeIds.Count -ne 4 -or $missingIds.Count -gt 0) {
  $foundList = if ($seenNodeIds.Count -gt 0) { (($seenNodeIds | Sort-Object) -join ", ") } else { "none" }
  $missingList = $missingIds -join ", "
  Write-Host ("  [ERROR] Expected 4 distinct node_ids (1..4). Found: [{0}]; Missing: [{1}]" -f $foundList, $missingList) -ForegroundColor Red
  $hasFailure = $true
}

Write-Host "`n=== Cluster Connectivity Matrix ===" -ForegroundColor Cyan
try {
  $headers = @{ "x-internal-token" = $resolvedToken }
  $c = Invoke-RestMethod -Method Post -Uri "$MonitorUrl/api/cluster/connectivity/check" -Headers $headers -TimeoutSec $TimeoutSec
  $meshOk = ($c.mesh_total_links -gt 0) -and ($c.mesh_ok_links -eq $c.mesh_total_links) -and ($c.db_ready -eq $true)
  $color = if ($meshOk) { "Green" } else { "Red" }
  Write-Host ("  Full-Mesh Links: {0}/{1} | PG Ready: {2} | Expected Run: {3}" -f $c.mesh_ok_links, $c.mesh_total_links, $c.db_ready, $c.expected_run_id) -ForegroundColor $color
  if (-not $meshOk) { $hasFailure = $true }
} catch {
  $errInfo = Get-WebErrorInfo $_
  if ($errInfo.StatusCode -eq 403) {
    Write-Host "  Connectivity check returned HTTP 403 (Monitor Dashboard is locked to localhost)." -ForegroundColor Red
    Write-Host "  Note: Run this script on Laptop 5 using -MonitorUrl http://127.0.0.1:8090 or pass a matching -InternalToken." -ForegroundColor Yellow
  } elseif ($errInfo.StatusCode) {
    Write-Host ("  Connectivity check failed (HTTP {0}): {1}" -f $errInfo.StatusCode, $_.Exception.Message) -ForegroundColor Red
  } else {
    Write-Host "  Connectivity check failed: $($_.Exception.Message)" -ForegroundColor Red
  }
  $hasFailure = $true
}

if ($hasFailure) {
  Write-Host "`n[FAIL] Cluster health check detected errors!" -ForegroundColor Red
  exit 1
}
Write-Host "`n[PASS] All 5 laptops & 12/12 full-mesh links are healthy!" -ForegroundColor Green
exit 0
