param(
  [string]$PgHost = "127.0.0.1",
  [int]$PgPort = 5432,
  [string]$User = "cinema_app",
  [string]$DbName = "cinema"
)

$ErrorActionPreference = "Stop"

$psql = Get-Command psql -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source
if (-not $psql) {
  $candidates = Get-ChildItem "C:\Program Files\PostgreSQL\*\bin\psql.exe" -ErrorAction SilentlyContinue | Sort-Object FullName -Descending
  if ($candidates) { $psql = $candidates[0].FullName }
}
if (-not $psql) { Write-Error "Khong tim thay psql.exe!" }

Write-Host "Resetting transactional tables on ${PgHost}:${PgPort}/${DbName} (< 50ms)..." -ForegroundColor Yellow
& $psql -h $PgHost -p $PgPort -U $User -d $DbName -v ON_ERROR_STOP=1 -c "TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;"
Write-Host "Reset completed cleanly (movies, rooms, seats, showtimes preserved)!" -ForegroundColor Green
