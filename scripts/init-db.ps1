param(
  [string]$PgHost = "127.0.0.1",
  [int]$PgPort = 5432,
  [string]$AdminUser = "postgres",
  [string]$DbName = "cinema",
  [string]$AppUser = "cinema_app",
  [string]$AppPassword = "cinema_local_dev"
)

$ErrorActionPreference = "Stop"
# Bug #76: Force UTF-8 client encoding so Vietnamese characters in 002_seed.sql never crash under WIN1252!
$env:PGCLIENTENCODING = "UTF8"

# Auto-detect psql.exe across PostgreSQL versions sorted semantically by [version] (#78)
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
  Write-Error "Khong tim thay psql.exe! Hay cai PostgreSQL hoac chay bang 'docker compose up -d'."
  exit 1
}

function Escape-SqlLiteral([string]$Value) {
  return $Value.Replace("'", "''")
}

function Assert-ValidSqlIdent([string]$Name, [string]$Label) {
  if ($Name -notmatch '^[a-zA-Z_][a-zA-Z0-9_]*$') {
    throw "Invalid SQL identifier for ${Label}: '$Name'"
  }
}

function Invoke-Psql {
  param([string[]]$Arguments)
  $out = & $psql @Arguments
  if ($LASTEXITCODE -ne 0) {
    throw "psql exited with code $LASTEXITCODE (args: $($Arguments -join ' '))"
  }
  return $out
}

Assert-ValidSqlIdent $DbName "DbName"
Assert-ValidSqlIdent $AppUser "AppUser"

Write-Host "Using psql: $psql (PGCLIENTENCODING=UTF8)" -ForegroundColor Cyan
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
  $escUser = Escape-SqlLiteral $AppUser
  $escPwd = Escape-SqlLiteral $AppPassword
  $escDb = Escape-SqlLiteral $DbName

  # Create or update app role password idempotently (#76)
  $setupSql = @"
DO `$`$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$escUser') THEN
    CREATE ROLE $AppUser LOGIN PASSWORD '$escPwd';
  ELSE
    ALTER ROLE $AppUser WITH LOGIN PASSWORD '$escPwd';
  END IF;
END `$`$;
"@
  Invoke-Psql @("-h", $PgHost, "-p", "$PgPort", "-U", $AdminUser, "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", $setupSql) | Out-Null

  $dbExists = Invoke-Psql @("-h", $PgHost, "-p", "$PgPort", "-U", $AdminUser, "-d", "postgres", "-tAc", "SELECT 1 FROM pg_database WHERE datname='$escDb'")
  if ("$dbExists".Trim() -ne "1") {
    Write-Host "Creating database '$DbName'..." -ForegroundColor Yellow
    Invoke-Psql @("-h", $PgHost, "-p", "$PgPort", "-U", $AdminUser, "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", "CREATE DATABASE $DbName OWNER $AppUser ENCODING 'UTF8';") | Out-Null
  }

  Write-Host "Applying migrations/001_schema.sql and 002_seed.sql..." -ForegroundColor Cyan
  Invoke-Psql @("-h", $PgHost, "-p", "$PgPort", "-U", $AdminUser, "-d", $DbName, "-v", "ON_ERROR_STOP=1", "-f", (Join-Path $root "migrations\001_schema.sql")) | Out-Null
  Invoke-Psql @("-h", $PgHost, "-p", "$PgPort", "-U", $AdminUser, "-d", $DbName, "-v", "ON_ERROR_STOP=1", "-f", (Join-Path $root "migrations\002_seed.sql")) | Out-Null

  $grantSql = @"
GRANT ALL PRIVILEGES ON DATABASE $DbName TO $AppUser;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO $AppUser;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO $AppUser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO $AppUser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO $AppUser;
"@
  Invoke-Psql @("-h", $PgHost, "-p", "$PgPort", "-U", $AdminUser, "-d", $DbName, "-v", "ON_ERROR_STOP=1", "-c", $grantSql) | Out-Null

  Write-Host "Database '$DbName' initialized & seeded cleanly on ${PgHost}:${PgPort}!" -ForegroundColor Green
} finally {
  if ($setTempPwd) { Remove-Item Env:\PGPASSWORD -ErrorAction SilentlyContinue }
}
