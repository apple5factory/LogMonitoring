#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

if [ ! -f ".env" ]; then
  cp .env.example .env
  echo "[INFO] .env créé depuis .env.example"
fi

echo "=== 1. Démarrage de Docker Compose (Redis, Elasticsearch, Kibana) ==="
docker compose up -d

echo "=== 2. Préparation de l'environnement Python ==="
if [ ! -d ".venv" ]; then
  python3 -m venv .venv
fi
PY=".venv/bin/python"
"$PY" -m pip install -q -r requirements.txt

echo "=== 3. Attente d'Elasticsearch et configuration ILM + Mapping ==="
for _ in $(seq 1 45); do
  if "$PY" -c "import os, requests; from dotenv import load_dotenv; load_dotenv(); r=requests.get(os.getenv('ELASTICSEARCH_URL','http://localhost:9200')+'/_cluster/health', auth=(os.getenv('ELASTIC_USERNAME','elastic'), os.getenv('ELASTIC_PASSWORD','')), timeout=2); exit(0 if r.status_code==200 else 1)"; then
    break
  fi
  sleep 2
done
"$PY" -m src.consumer.setup_es

echo "=== 4. Configuration Kibana (Data View, Dashboard, Alerte) ==="
"$PY" -m kibana.setup_kibana
"$PY" -m kibana.setup_alert

echo "=== 5. Exécution du pipeline de démonstration ==="
"$PY" -m src.producer.redis_producer --count 200 --interval 0
"$PY" -m scripts.simulate_incident --count 200
"$PY" -m src.consumer.redis_consumer --drain

echo "=== 6. Vérification des requêtes Elasticsearch ==="
"$PY" -m queries.run_queries

echo ""
echo "====================================================="
echo "  DÉMONSTRATION PRÊTE !"
echo "  Kibana        : http://localhost:5601"
echo "  Dashboard     : http://localhost:5601/app/dashboards#/view/dashboard-log-monitoring"
echo "  Alertes       : http://localhost:5601/app/management/insightsAndAlerting/triggersActions/rules"
echo "  Elasticsearch : http://localhost:9200"
echo "  Redis         : redis://localhost:6380/0"
echo "====================================================="
