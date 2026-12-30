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
    $WslPath = ($ProjectDir -replace "\\", "/") -replace "^([A-Za-z]):", { "/mnt/" + $_.Groups[1].Value.ToLower() }
    wsl -d Ubuntu -u root -- bash -c "sysctl -w vm.max_map_count=262144 >/dev/null; service docker status >/dev/null || service docker start; cd '$WslPath' && docker compose up -d"
}

Write-Host "=== 2. Préparation de l'environnement Python ==="
if (-not (Test-Path ".venv\Scripts\python.exe")) {
    python -m venv .venv
}
$Py = ".\.venv\Scripts\python.exe"
& $Py -m pip install -q -r requirements.txt

Write-Host "=== 3. Attente d'Elasticsearch et configuration ILM + Mapping ==="
for ($i = 0; $i -lt 45; $i++) {
    try {
        $resp = & $Py -c "import os, requests; from dotenv import load_dotenv; load_dotenv(); r=requests.get(os.getenv('ELASTICSEARCH_URL','http://localhost:9200')+'/_cluster/health', auth=(os.getenv('ELASTIC_USERNAME','elastic'), os.getenv('ELASTIC_PASSWORD','')), timeout=2); exit(0 if r.status_code==200 else 1)"
        if ($LASTEXITCODE -eq 0) { break }
    } catch {}
    Start-Sleep -Seconds 2
}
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
