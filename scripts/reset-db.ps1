param(
  [string]$PgHost = "127.0.0.1",
  [int]$PgPort = 5432,
  [string]$User = "cinema_app",
  [string]$DbName = "cinema",
  [switch]$Docker,
  [string]$ContainerName = "distributed-cinema-pg"
)

$ErrorActionPreference = "Stop"
$env:PGCLIENTENCODING = "UTF8"

$root = Split-Path -Parent $PSScriptRoot
$setTempPwd = $false
$loadedFromEnv = $false

$envFile = Join-Path $root ".env"
if (Test-Path -LiteralPath $envFile) {
  $rawEnv = [System.IO.File]::ReadAllText($envFile, [System.Text.Encoding]::UTF8)
  if ($rawEnv.Length -gt 0 -and $rawEnv[0] -eq [char]0xFEFF) {
    $rawEnv = $rawEnv.Substring(1)
  }
  $dbUrl = $null
  foreach ($line in ($rawEnv -split "`r?`n")) {
    $trimmed = $line.Trim()
    if ([string]::IsNullOrWhiteSpace($trimmed) -or $trimmed.StartsWith("#")) { continue }
    if ($trimmed -match '^\s*DATABASE_URL\s*=\s*(.*)$') {
      $val = $Matches[1].Trim()
      if (($val.StartsWith('"') -and $val.EndsWith('"') -and $val.Length -ge 2) -or
          ($val.StartsWith("'") -and $val.EndsWith("'") -and $val.Length -ge 2)) {
        $val = $val.Substring(1, $val.Length - 2)
      }
      $dbUrl = $val
      break
    }
  }

  if (-not [string]::IsNullOrWhiteSpace($dbUrl)) {
    try {
      $uri = [System.Uri]::new($dbUrl)
      if ($uri.Scheme -match '^postgres(ql)?$') {
        $loadedFromEnv = $true
        if (-not $PSBoundParameters.ContainsKey("PgHost") -and -not [string]::IsNullOrWhiteSpace($uri.Host)) {
          $PgHost = $uri.Host
        }
        if (-not $PSBoundParameters.ContainsKey("PgPort") -and -not $Docker -and $uri.Port -gt 0) {
          $PgPort = $uri.Port
        }
        $pathDb = $uri.AbsolutePath.TrimStart('/')
        if (-not $PSBoundParameters.ContainsKey("DbName") -and -not [string]::IsNullOrWhiteSpace($pathDb)) {
          $DbName = [System.Uri]::UnescapeDataString($pathDb)
        }
        if (-not [string]::IsNullOrWhiteSpace($uri.UserInfo)) {
          $parts = $uri.UserInfo.Split([char[]]@(':'), 2)
          if (-not $PSBoundParameters.ContainsKey("User") -and -not [string]::IsNullOrWhiteSpace($parts[0])) {
            $User = [System.Uri]::UnescapeDataString($parts[0])
          }
          if (-not $env:PGPASSWORD -and $parts.Length -ge 2) {
            $env:PGPASSWORD = [System.Uri]::UnescapeDataString($parts[1])
            $setTempPwd = $true
          }
        }
      }
    } catch {
      Write-Host "[WARN] Could not parse DATABASE_URL in .env as URI: $($_.Exception.Message)" -ForegroundColor Yellow
    }
  }
}

if ($Docker -and -not $PSBoundParameters.ContainsKey("PgPort")) {
  $PgPort = 5433
}

if (-not $env:PGPASSWORD) {
  $env:PGPASSWORD = "cinema_local_dev"
  $setTempPwd = $true
  Write-Host "[INFO] Zero-Config mode (no PGPASSWORD or .env DATABASE_URL password): using default dev password 'cinema_local_dev' for user '$User'." -ForegroundColor DarkCyan
} elseif ($loadedFromEnv -and $setTempPwd) {
  Write-Host "[INFO] Loaded PostgreSQL connection settings from .env DATABASE_URL." -ForegroundColor DarkCyan
}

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
  # Auto-detect psql.exe across PostgreSQL versions (handles single-number PG 10-18+ dirs like "18")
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
    Write-Error "Khong tim thay psql.exe! Hay cai PostgreSQL hoac dung '-Docker'."
  }
  exit 1
}

Write-Host "[CANH BAO] Neu Monitor va 4 Booking Nodes dang chay, hay dung nut 'Reset cụm' (POST /api/demo/reset) tren Monitor Dashboard thay vi TRUNCATE SQL truc tiep (de reset dong bo RAM/Lamport Clock/run_id)." -ForegroundColor Yellow

try {
  $truncateSql = "SET lock_timeout = '3s'; TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;"
  if ($useDockerExec) {
    Write-Host "Resetting transactional tables inside Docker container '$ContainerName' (${DbName} as '$User', lock_timeout=3s)..." -ForegroundColor Cyan
  } else {
    Write-Host "Resetting transactional tables on ${PgHost}:${PgPort}/${DbName} as '$User' (lock_timeout=3s)..." -ForegroundColor Cyan
  }
  $prevEap = $ErrorActionPreference
  $ErrorActionPreference = "Continue"
  try {
    if ($useDockerExec) {
      & $dockerCmd exec -e PGCLIENTENCODING=UTF8 $ContainerName psql -U $User -d $DbName -v ON_ERROR_STOP=1 -c $truncateSql
    } else {
      & $psql -h $PgHost -p $PgPort -U $User -d $DbName -v ON_ERROR_STOP=1 -c $truncateSql
    }
    $exitCode = $LASTEXITCODE
  } finally {
    $ErrorActionPreference = $prevEap
  }
  if ($exitCode -ne 0) {
    Write-Error "psql TRUNCATE failed with exit code $exitCode"
    exit $exitCode
  }
  Write-Host "Reset completed cleanly (movies, rooms, seats, showtimes preserved)!" -ForegroundColor Green
} finally {
  if ($setTempPwd) { Remove-Item Env:\PGPASSWORD -ErrorAction SilentlyContinue }
}
