param(
  [string]$PgHost = "127.0.0.1",
  [int]$PgPort = 5432,
  [string]$AdminUser = "postgres",
  [string]$DbName = "cinema",
  [string]$AppUser = "cinema_app",
  [string]$AppPassword = "cinema_local_dev",
  [switch]$Docker,
  [string]$ContainerName = "distributed-cinema-pg"
)

$ErrorActionPreference = "Stop"
# Force UTF-8 client encoding so Vietnamese characters in 002_seed.sql never crash under WIN1252
$env:PGCLIENTENCODING = "UTF8"

if ($Docker) {
  if (-not $PSBoundParameters.ContainsKey("PgPort")) {
    $PgPort = 5433
  }
  if (-not $PSBoundParameters.ContainsKey("AdminUser")) {
    $AdminUser = $AppUser
  }
}

# Auto-detect psql.exe across PostgreSQL versions (handles single-number PG 10-18+ dirs like "18")
$useDockerExec = $false
$dockerCmd = $null
$psql = $null

if ($Docker) {
  $dockerCmd = Get-Command docker -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source
  if ($dockerCmd) {
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $running = & $dockerCmd ps --filter "name=^/${ContainerName}$" --format "{{.Names}}" 2>$null
    $ErrorActionPreference = $prevEap
    if ("$running".Trim() -eq $ContainerName) {
      $useDockerExec = $true
    }
  }
}

if (-not $useDockerExec) {
  $psql = Get-Command psql -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source
  if (-not $psql) {
    $candidates = @(
      Get-ChildItem "C:\Program Files\PostgreSQL\*\bin\psql.exe" -ErrorAction SilentlyContinue |
        Sort-Object {
          $verStr = Split-Path -Leaf (Split-Path -Parent (Split-Path -Parent $_.FullName))
          $clean = ($verStr -replace '^[^0-9]*', '') -replace '[^0-9.].*$', ''
          if ($clean -and $clean -notmatch '\.') { $clean = "$clean.0" }
          try { [version]$clean } catch { [version]"0.0" }
        } -Descending
    )
    if ($candidates.Count -gt 0) { $psql = $candidates[0].FullName }
  }
}

if (-not $useDockerExec -and -not $psql) {
  if ($Docker) {
    Write-Error "Khong tim thay container Docker '$ContainerName' dang chay va cung khong co psql.exe! Hay chay 'docker compose up -d' truoc."
  } else {
    Write-Error "Khong tim thay psql.exe! Hay cai PostgreSQL hoac dung Docker ('docker compose up -d' roi '.\scripts\init-db.ps1 -Docker')."
  }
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

function Invoke-DockerPsql {
  param(
    [string]$Database,
    [string]$SqlText,
    [string]$FilePath,
    [switch]$TuplesOnly
  )
  $psi = New-Object System.Diagnostics.ProcessStartInfo
  $psi.FileName = $dockerCmd
  $psi.UseShellExecute = $false
  $psi.RedirectStandardInput = $true
  $psi.RedirectStandardOutput = $true
  $psi.RedirectStandardError = $true
  $psi.StandardOutputEncoding = [System.Text.Encoding]::UTF8
  $psi.StandardErrorEncoding = [System.Text.Encoding]::UTF8
  $extra = if ($TuplesOnly) { "-tA " } else { "" }
  $psi.Arguments = "exec -i -e PGCLIENTENCODING=UTF8 $ContainerName psql -U $AdminUser -d $Database ${extra}-v ON_ERROR_STOP=1"

  $proc = [System.Diagnostics.Process]::Start($psi)
  try {
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    $payload = if ($FilePath) { [System.IO.File]::ReadAllText($FilePath, [System.Text.Encoding]::UTF8) } else { $SqlText }
    if ($payload.Length -gt 0 -and $payload[0] -eq [char]0xFEFF) { $payload = $payload.Substring(1) }
    $bytes = $utf8NoBom.GetBytes($payload + "`n")
    $proc.StandardInput.BaseStream.Write($bytes, 0, $bytes.Length)
    $proc.StandardInput.BaseStream.Flush()
    $proc.StandardInput.Close()

    $stdout = $proc.StandardOutput.ReadToEnd()
    $stderr = $proc.StandardError.ReadToEnd()
    $proc.WaitForExit()
    if ($proc.ExitCode -ne 0) {
      throw "docker exec psql exited with code $($proc.ExitCode): $stderr"
    }
    return $stdout
  } finally {
    $proc.Dispose()
  }
}

function Invoke-Psql {
  param(
    [string]$Database,
    [string]$SqlText,
    [string]$FilePath,
    [switch]$TuplesOnly
  )
  if ($useDockerExec) {
    return Invoke-DockerPsql -Database $Database -SqlText $SqlText -FilePath $FilePath -TuplesOnly:$TuplesOnly
  }
  $argsList = @("-h", $PgHost, "-p", "$PgPort", "-U", $AdminUser, "-d", $Database, "-v", "ON_ERROR_STOP=1")
  if ($TuplesOnly) { $argsList += "-tA" }
  if ($FilePath) { $argsList += @("-f", $FilePath) } else { $argsList += @("-c", $SqlText) }

  # Temporarily relax ErrorActionPreference so benign PostgreSQL NOTICE messages on stderr
  # do not abort the script under PowerShell 5.1; rely on -v ON_ERROR_STOP=1 + $LASTEXITCODE.
  $prevEap = $ErrorActionPreference
  $ErrorActionPreference = "Continue"
  try {
    $out = & $psql @argsList
    $exitCode = $LASTEXITCODE
  } finally {
    $ErrorActionPreference = $prevEap
  }
  if ($exitCode -ne 0) {
    throw "psql exited with code $exitCode"
  }
  return ($out -join "`n")
}

Assert-ValidSqlIdent $DbName "DbName"
Assert-ValidSqlIdent $AppUser "AppUser"
Assert-ValidSqlIdent $AdminUser "AdminUser"

$root = Split-Path -Parent $PSScriptRoot
if ($useDockerExec) {
  Write-Host "Using Docker container '$ContainerName' (psql inside container, host port=${PgHost}:${PgPort}/${DbName})" -ForegroundColor Cyan
  $ready = $false
  for ($try = 0; $try -lt 20; $try++) {
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    & $dockerCmd exec $ContainerName pg_isready -U $AdminUser -d $DbName 2>$null | Out-Null
    $rc = $LASTEXITCODE
    $ErrorActionPreference = $prevEap
    if ($rc -eq 0) { $ready = $true; break }
    Start-Sleep -Milliseconds 500
  }
  if (-not $ready) {
    throw "PostgreSQL inside container '$ContainerName' did not become ready within 10s!"
  }
} else {
  Write-Host "Using psql: $psql (PGCLIENTENCODING=UTF8, target=${PgHost}:${PgPort}/${DbName})" -ForegroundColor Cyan
}

$setTempPwd = $false
if (-not $useDockerExec -and -not $env:PGPASSWORD) {
  if ($Docker) {
    $env:PGPASSWORD = $AppPassword
    $setTempPwd = $true
    Write-Host "[INFO] -Docker mode: using AppPassword for '$AdminUser' on ${PgHost}:${PgPort}." -ForegroundColor DarkCyan
  } else {
    $sec = Read-Host "Nhap mat khau user '$AdminUser' (mat khau ban dat luc cai PostgreSQL, chi nhap 1 lan)" -AsSecureString
    $bstr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec)
    try {
      $env:PGPASSWORD = [System.Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
      $setTempPwd = $true
    } finally {
      [System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    }
  }
}

try {
  $escUser = Escape-SqlLiteral $AppUser
  $escPwd = Escape-SqlLiteral $AppPassword
  $escDb = Escape-SqlLiteral $DbName

  # Create or update app role password idempotently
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
  Invoke-Psql -Database "postgres" -SqlText $setupSql | Out-Null

  $dbExists = Invoke-Psql -Database "postgres" -SqlText "SELECT 1 FROM pg_database WHERE datname='$escDb'" -TuplesOnly
  if ("$dbExists".Trim() -ne "1") {
    Write-Host "Creating database '$DbName'..." -ForegroundColor Yellow
    Invoke-Psql -Database "postgres" -SqlText "CREATE DATABASE $DbName OWNER $AppUser ENCODING 'UTF8';" | Out-Null
  }

  Write-Host "Applying migrations/001_schema.sql and 002_seed.sql..." -ForegroundColor Cyan
  Invoke-Psql -Database $DbName -FilePath (Join-Path $root "migrations\001_schema.sql") | Out-Null
  Invoke-Psql -Database $DbName -FilePath (Join-Path $root "migrations\002_seed.sql") | Out-Null

  # Include USAGE, CREATE ON SCHEMA public for PostgreSQL 15+ compatibility
  $grantSql = @"
GRANT ALL PRIVILEGES ON DATABASE $DbName TO $AppUser;
GRANT USAGE, CREATE ON SCHEMA public TO $AppUser;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO $AppUser;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO $AppUser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO $AppUser;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO $AppUser;
"@
  Invoke-Psql -Database $DbName -SqlText $grantSql | Out-Null

  Write-Host "Database '$DbName' initialized & seeded cleanly on ${PgHost}:${PgPort}!" -ForegroundColor Green
} finally {
  if ($setTempPwd) { Remove-Item Env:\PGPASSWORD -ErrorAction SilentlyContinue }
}
