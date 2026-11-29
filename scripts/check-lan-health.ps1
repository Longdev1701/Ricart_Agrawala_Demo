param(
  [string]$MonitorUrl = "http://127.0.0.1:8090",
  [string[]]$NodeUrls = @(
    "http://127.0.0.1:8081",
    "http://127.0.0.1:8082",
    "http://127.0.0.1:8083",
    "http://127.0.0.1:8084"
  ),
  [int]$TimeoutSec = 8
)

$hasFailure = $false
$expectedRunId = $null

Write-Host "=== Checking Monitor ($MonitorUrl/health) ===" -ForegroundColor Cyan
try {
  $m = Invoke-RestMethod -Uri "$MonitorUrl/health" -TimeoutSec $TimeoutSec
  $expectedRunId = $m.run_id
  if ($m.db_ready) {
    Write-Host ("  Monitor OK: run_id={0}, db_ready={1}, ingest={2}" -f $m.run_id, $m.db_ready, $m.ingest_enabled) -ForegroundColor Green
  } else {
    Write-Host ("  Monitor DEGRADED (PostgreSQL DOWN): run_id={0}, db_ready={1}" -f $m.run_id, $m.db_ready) -ForegroundColor Red
    $hasFailure = $true
  }
} catch {
  Write-Host "  Monitor FAILED: $_" -ForegroundColor Red
  $hasFailure = $true
}

Write-Host "`n=== Checking 4 Booking Nodes ===" -ForegroundColor Cyan
foreach ($u in $NodeUrls) {
  try {
    $h = Invoke-RestMethod -Uri "$u/health" -TimeoutSec $TimeoutSec
    $runMatch = (-not $expectedRunId) -or ($h.run_id -eq $expectedRunId)
    $ok = $h.storage_reachable -and $runMatch -and ($h.active_fault -ne "DEAD")
    $color = if ($ok) { "Green" } else { "Red" }
    Write-Host ("  Node {0} ({1}): run_id={2} (match={3}) | mode={4} | epoch={5} | storage_ok={6} | fault={7}" -f $h.node_id, $u, $h.run_id, $runMatch, $h.fault_mode, $h.epoch, $h.storage_reachable, $h.active_fault) -ForegroundColor $color
    if (-not $ok) { $hasFailure = $true }
  } catch {
    Write-Host "  $u FAILED: $_" -ForegroundColor Red
    $hasFailure = $true
  }
}

Write-Host "`n=== Cluster Connectivity Matrix ===" -ForegroundColor Cyan
try {
  $c = Invoke-RestMethod -Method Post -Uri "$MonitorUrl/api/cluster/connectivity/check" -TimeoutSec $TimeoutSec
  $meshOk = ($c.mesh_ok_links -eq $c.mesh_total_links) -and $c.db_ready
  $color = if ($meshOk) { "Green" } else { "Red" }
  Write-Host ("  Full-Mesh Links: {0}/{1} | PG Ready: {2} | Expected Run: {3}" -f $c.mesh_ok_links, $c.mesh_total_links, $c.db_ready, $c.expected_run_id) -ForegroundColor $color
  if (-not $meshOk) { $hasFailure = $true }
} catch {
  Write-Host "  Connectivity check failed: $_" -ForegroundColor Red
  $hasFailure = $true
}

if ($hasFailure) {
  Write-Host "`n[FAIL] Cluster health check detected errors!" -ForegroundColor Red
  exit 1
}
Write-Host "`n[PASS] All 5 laptops & 12/12 full-mesh links are healthy!" -ForegroundColor Green
exit 0
