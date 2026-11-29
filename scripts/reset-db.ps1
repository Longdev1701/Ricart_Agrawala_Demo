param(
  [string]$PgHost = "127.0.0.1",
  [int]$PgPort = 5432,
  [string]$User = "cinema_app",
  [string]$DbName = "cinema",
  [switch]$Docker
)

$ErrorActionPreference = "Stop"
$env:PGCLIENTENCODING = "UTF8"
if ($Docker -and -not $PSBoundParameters.ContainsKey("PgPort")) {
  $PgPort = 5433
}

$root = Split-Path -Parent $PSScriptRoot
$setTempPwd = $false
if (-not $env:PGPASSWORD) {
  $envFile = Join-Path $root ".env"
  if (Test-Path $envFile) {
    $dbLine = Get-Content $envFile | Where-Object { $_ -match '^\s*DATABASE_URL\s*=' } | Select-Object -First 1
    if ($dbLine -and $dbLine -match 'postgres(?:ql)?://[^:]+:([^@]+)@') {
      $env:PGPASSWORD = $Matches[1]
      $setTempPwd = $true
    }
  }
}

$psql = Get-Command psql -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source
if (-not $psql) {
  $candidates = Get-ChildItem "C:\Program Files\PostgreSQL\*\bin\psql.exe" -ErrorAction SilentlyContinue |
    Sort-Object {
      $verStr = Split-Path -Leaf (Split-Path -Parent (Split-Path -Parent $_.FullName))
      try { [version]($verStr -replace '[^0-9.]', '') } catch { [version]"0.0" }
    } -Descending
  if ($candidates) { $psql = $candidates[0].FullName }
}
if (-not $psql) {
  Write-Error "Khong tim thay psql.exe!"
  exit 1
}

try {
  Write-Host "Resetting transactional tables on ${PgHost}:${PgPort}/${DbName} (lock_timeout=3s)..." -ForegroundColor Yellow
  & $psql -h $PgHost -p $PgPort -U $User -d $DbName -v ON_ERROR_STOP=1 -c "SET lock_timeout = '3s'; TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;"
  if ($LASTEXITCODE -ne 0) {
    Write-Error "psql TRUNCATE failed with exit code $LASTEXITCODE"
    exit $LASTEXITCODE
  }
  Write-Host "Reset completed cleanly (movies, rooms, seats, showtimes preserved)!" -ForegroundColor Green
} finally {
  if ($setTempPwd) { Remove-Item Env:\PGPASSWORD -ErrorAction SilentlyContinue }
}
