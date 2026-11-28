param(
  [string]$PgHost = "127.0.0.1",
  [int]$PgPort = 5432,
  [string]$AdminUser = "postgres",
  [string]$DbName = "cinema",
  [string]$AppUser = "cinema_app",
  [string]$AppPassword = "cinema_local_dev"
)

$ErrorActionPreference = "Stop"

# Auto-detect psql.exe across PostgreSQL 15..18 installations on Windows
$psql = Get-Command psql -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source
if (-not $psql) {
  $candidates = Get-ChildItem "C:\Program Files\PostgreSQL\*\bin\psql.exe" -ErrorAction SilentlyContinue | Sort-Object FullName -Descending
  if ($candidates) { $psql = $candidates[0].FullName }
}
if (-not $psql) {
  Write-Error "Khong tim thay psql.exe! Hay cai PostgreSQL hoac chay bang 'docker compose up -d'."
}

Write-Host "Using psql: $psql" -ForegroundColor Cyan
$root = Split-Path -Parent $PSScriptRoot

$setTempPwd = $false
if (-not $env:PGPASSWORD) {
  $sec = Read-Host "Nhap mat khau user '$AdminUser' (mat khau ban dat luc cai PostgreSQL, chi nhap 1 lan)" -AsSecureString
  $bstr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec)
  try {
    $env:PGPASSWORD = [System.Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
    $setTempPwd = $true
  } finally {
    [System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
  }
}

try {
  # Create app role & database if missing (safe & idempotent)
  $setupSql = @"
DO `$`$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$AppUser') THEN
    CREATE ROLE $AppUser LOGIN PASSWORD '$AppPassword';
  END IF;
END `$`$;
"@
  & $psql -h $PgHost -p $PgPort -U $AdminUser -d postgres -v ON_ERROR_STOP=1 -c $setupSql

  $dbExists = & $psql -h $PgHost -p $PgPort -U $AdminUser -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$DbName'"
  if ("$dbExists".Trim() -ne "1") {
    Write-Host "Creating database '$DbName'..." -ForegroundColor Yellow
    & $psql -h $PgHost -p $PgPort -U $AdminUser -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE $DbName OWNER $AppUser;"
  }

  Write-Host "Applying migrations/001_schema.sql and 002_seed.sql..." -ForegroundColor Cyan
  & $psql -h $PgHost -p $PgPort -U $AdminUser -d $DbName -v ON_ERROR_STOP=1 -f (Join-Path $root "migrations\001_schema.sql")
  & $psql -h $PgHost -p $PgPort -U $AdminUser -d $DbName -v ON_ERROR_STOP=1 -f (Join-Path $root "migrations\002_seed.sql")

  $grantSql = @"
GRANT ALL PRIVILEGES ON DATABASE $DbName TO $AppUser;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO $AppUser;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO $AppUser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO $AppUser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO $AppUser;
"@
  & $psql -h $PgHost -p $PgPort -U $AdminUser -d $DbName -v ON_ERROR_STOP=1 -c $grantSql

  Write-Host "Database '$DbName' initialized & seeded on ${PgHost}:${PgPort}!" -ForegroundColor Green
} finally {
  if ($setTempPwd) { Remove-Item Env:\PGPASSWORD -ErrorAction SilentlyContinue }
}
