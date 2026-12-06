$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $repoRoot

docker info *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker daemon tidak aktif. Nyalakan Docker Desktop terlebih dahulu."
    exit 1
}

if (-not (Test-Path ".env")) {
    Copy-Item "src\.env.example" ".env"
    Write-Host "[info] Membuat .env dari src\.env.example"
}

function Get-EnvVal([string]$Key, [string]$DefaultVal) {
    $envVal = [Environment]::GetEnvironmentVariable($Key)
    if ($envVal) { return $envVal }
    if (Test-Path ".env") {
        $match = Select-String -Path ".env" -Pattern "^${Key}=(.*)$" | Select-Object -Last 1
        if ($match) { return $match.Matches[0].Groups[1].Value.Trim() }
    }
    return $DefaultVal
}

$projectName = if ($env:COMPOSE_PROJECT_NAME) {
    $env:COMPOSE_PROJECT_NAME.ToLower()
} else {
    ((Split-Path -Leaf $repoRoot).ToLower() -replace '[^a-z0-9_-]', '')
}

$dashboardPort = Get-EnvVal "DASHBOARD_PORT" "5000"
$airflowPort   = Get-EnvVal "AIRFLOW_PORT" "8080"
$postgresPort  = Get-EnvVal "POSTGRES_HOST_PORT" "5432"
$mqttPort      = Get-EnvVal "MQTT_HOST_PORT" "1883"
$kafkaPort     = Get-EnvVal "KAFKA_HOST_PORT" "9092"
$neededPorts   = @($dashboardPort, $airflowPort, $postgresPort, $mqttPort, $kafkaPort)

$conflicts = @()
$running = docker ps --format "{{.Names}}`t{{.Ports}}"
foreach ($line in $running) {
    if (-not $line) { continue }
    $parts = $line -split "`t", 2
    $cname = $parts[0]
    $cports = if ($parts.Length -gt 1) { $parts[1] } else { "" }
    if ($cname -like "${projectName}-*") { continue }
    foreach ($port in $neededPorts) {
        if ($cports -match "(:|->)${port}->") {
            $conflicts += "Port $port sedang dipakai container '$cname'"
        }
    }
}

if ($conflicts.Count -gt 0) {
    Write-Host "Ditemukan bentrok port dengan container Docker lain:" -ForegroundColor Red
    $conflicts | ForEach-Object { Write-Host "  - $_" -ForegroundColor Red }
    Write-Host "Hentikan container tersebut dengan 'docker stop <nama>' atau ubah port di .env." -ForegroundColor Yellow
    exit 1
}

Write-Host "[info] Menjalankan PID-C-05 dengan Docker Compose..."
docker compose up --build -d --remove-orphans
if ($LASTEXITCODE -ne 0) {
    Write-Host ""
    Write-Host "[warn] Build gagal. Jika error menyebut 'parent snapshot ... not found', jalankan:" -ForegroundColor Yellow
    Write-Host "       docker builder prune -af; .\src\scripts\start.ps1" -ForegroundColor Yellow
    exit 1
}

Write-Host ""
Write-Host "PID-C-05 berjalan!" -ForegroundColor Green
Write-Host "  - Dashboard Live & Historis : http://127.0.0.1:$dashboardPort"
Write-Host "  - Airflow UI                : http://127.0.0.1:$airflowPort (default: admin / admin)"
Write-Host ""
Write-Host "Catatan:"
Write-Host "  - Tunggu ~1 menit sampai Airflow berstatus healthy (cek: docker compose ps)."
Write-Host "  - Pada run pertama, backfill 7 hari & ETL warehouse berjalan otomatis di Airflow (~4-5 menit)."
Write-Host "  - Untuk menghentikan: docker compose down"
