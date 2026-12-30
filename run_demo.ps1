$ErrorActionPreference = "Stop"

$ProjectDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectDir

if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "[INFO] .env créé depuis .env.example"
}

Write-Host "=== 1. Démarrage de Docker Compose (Redis, Elasticsearch, Kibana) ==="
if (Get-Command docker -ErrorAction SilentlyContinue) {
    docker compose up -d
} else {
    Start-Process -WindowStyle Hidden -FilePath "wsl.exe" -ArgumentList "-d", "Ubuntu", "-u", "root", "--", "sleep", "infinity"
    $WslPath = "/mnt/" + $ProjectDir.Substring(0,1).ToLower() + ($ProjectDir.Substring(2) -replace "\\","/")
    wsl -d Ubuntu -u root -- bash -c "sysctl -w vm.max_map_count=262144 >/dev/null; service docker status >/dev/null || service docker start; cd '$WslPath' && docker compose up -d"
}

Write-Host "=== 2. Préparation de l'environnement Python ==="
if (-not (Test-Path ".venv\Scripts\python.exe")) {
    python -m venv .venv
}
$Py = ".\.venv\Scripts\python.exe"
& $Py -m pip install -q -r requirements.txt

Write-Host "=== 3. Vérification de Redis, Elasticsearch et Kibana ==="
$ErrorActionPreference = "Continue"
$redisReady = $false
for ($i = 0; $i -lt 15; $i++) {
    & $Py -c "import os, sys, redis; from dotenv import load_dotenv; load_dotenv();
try:
    redis.Redis.from_url(os.getenv('REDIS_URL','redis://localhost:6380/0'), socket_connect_timeout=2).ping()
except Exception:
    sys.exit(1)"
    if ($LASTEXITCODE -eq 0) { $redisReady = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $redisReady) {
    Write-Error "[ERREUR] Redis est inaccessible sur localhost:6380 après 30 secondes."
    exit 1
}

$esReady = $false
for ($i = 0; $i -lt 45; $i++) {
    & $Py -c "import os, sys, requests; from dotenv import load_dotenv; load_dotenv();
try:
    r = requests.get(os.getenv('ELASTICSEARCH_URL','http://localhost:9200')+'/_cluster/health', auth=(os.getenv('ELASTIC_USERNAME','elastic'), os.getenv('ELASTIC_PASSWORD','')), timeout=2)
    sys.exit(0 if r.status_code == 200 else 1)
except Exception:
    sys.exit(1)"
    if ($LASTEXITCODE -eq 0) { $esReady = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $esReady) {
    Write-Error "[ERREUR] Elasticsearch est inaccessible sur http://localhost:9200 après 90 secondes."
    exit 1
}

$kibanaReady = $false
for ($i = 0; $i -lt 50; $i++) {
    & $Py -c "import os, sys, requests; from dotenv import load_dotenv; load_dotenv();
try:
    r = requests.get(os.getenv('KIBANA_URL','http://localhost:5601')+'/api/status', auth=(os.getenv('ELASTIC_USERNAME','elastic'), os.getenv('ELASTIC_PASSWORD','')), timeout=3)
    lvl = r.json().get('status',{}).get('overall',{}).get('level') if r.status_code == 200 else None
    sys.exit(0 if lvl in ('available','degraded') else 1)
except Exception:
    sys.exit(1)"
    if ($LASTEXITCODE -eq 0) { $kibanaReady = $true; break }
    Start-Sleep -Seconds 3
}
if (-not $kibanaReady) {
    Write-Error "[ERREUR] Kibana est inaccessible sur http://localhost:5601 après 150 secondes."
    exit 1
}
$ErrorActionPreference = "Stop"

& $Py -m src.consumer.setup_es

Write-Host "=== 4. Configuration Kibana (Data View, Dashboard, Alerte) ==="
& $Py -m kibana.setup_kibana
& $Py -m kibana.setup_alert

Write-Host "=== 5. Exécution du pipeline de démonstration ==="
& $Py -m src.producer.redis_producer --count 200 --interval 0
& $Py -m scripts.simulate_incident --count 200
& $Py -m src.consumer.redis_consumer --drain

Write-Host "=== 6. Vérification des requêtes Elasticsearch ==="
& $Py -m queries.run_queries

Write-Host ""
Write-Host "====================================================="
Write-Host "  DÉMONSTRATION PRÊTE !"
Write-Host "  Kibana        : http://localhost:5601"
Write-Host "  Dashboard     : http://localhost:5601/app/dashboards#/view/dashboard-log-monitoring"
Write-Host "  Alertes       : http://localhost:5601/app/management/insightsAndAlerting/triggersActions/rules"
Write-Host "  Elasticsearch : http://localhost:9200"
Write-Host "  Redis         : redis://localhost:6380/0"
Write-Host "====================================================="
