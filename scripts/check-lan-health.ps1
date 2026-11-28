param(
  [string]$MonitorUrl = "http://127.0.0.1:8090",
  [string[]]$NodeUrls = @(
    "http://127.0.0.1:8081",
    "http://127.0.0.1:8082",
    "http://127.0.0.1:8083",
    "http://127.0.0.1:8084"
  )
)

Write-Host "=== Checking Monitor ($MonitorUrl/health) ===" -ForegroundColor Cyan
try {
  $m = Invoke-RestMethod -Uri "$MonitorUrl/health" -TimeoutSec 2
  Write-Host ("  Monitor OK: run_id={0}, db_ready={1}, ingest={2}" -f $m.run_id, $m.db_ready, $m.ingest_enabled) -ForegroundColor Green
} catch {
  Write-Host "  Monitor FAILED: $_" -ForegroundColor Red
}

Write-Host "`n=== Checking 4 Booking Nodes ===" -ForegroundColor Cyan
foreach ($u in $NodeUrls) {
  try {
    $h = Invoke-RestMethod -Uri "$u/health" -TimeoutSec 2
    Write-Host ("  Node {0} ({1}): OK | run_id={2} | mode={3} | epoch={4} | storage_ok={5}" -f $h.node_id, $u, $h.run_id, $h.fault_mode, $h.epoch, $h.storage_reachable) -ForegroundColor Green
  } catch {
    Write-Host "  $u FAILED: $_" -ForegroundColor Red
  }
}

Write-Host "`n=== Cluster Connectivity Matrix ===" -ForegroundColor Cyan
try {
  $c = Invoke-RestMethod -Method Post -Uri "$MonitorUrl/api/cluster/connectivity/check" -TimeoutSec 4
  Write-Host ("  Full-Mesh Links: {0}/{1} | PG Ready: {2}" -f $c.mesh_ok_links, $c.mesh_total_links, $c.db_ready) -ForegroundColor Green
} catch {
  Write-Host "  Connectivity check failed: $_" -ForegroundColor Red
}
