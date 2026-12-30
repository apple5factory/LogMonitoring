# LogMonitoring — Centralisation et Supervision des Logs

Projet NoSQL de centralisation, d'indexation fiable et de supervision temps réel des journaux applicatifs, système et d'accès HTTP.

## Architecture du pipeline

```
Générateur Python (src/generator/log_generator.py)
        │  Validation JSON Schema (schemas/event.schema.json)
        ▼
Producteur Redis (src/producer/redis_producer.py)
        │  XADD logs:events (champ payload)
        ▼
Redis Streams (localhost:6380) ──► logs:dead-letter (messages invalides)
        │  Consumer Group : logs-indexer
        │  Consumer       : elasticsearch-consumer
        ▼
Consumer Python (src/consumer/redis_consumer.py)
        │  Bulk idempotent (_id = event_id) + XACK sélectif + XAUTOCLAIM
        ▼
Elasticsearch 8.17.2 (http://localhost:9200)
        │  Index quotidiens logs-events-YYYY.MM.DD + ILM (hot / warm / delete)
        ▼
Kibana 8.17.2 (http://localhost:5601)
        │  Data View + Dashboard + Alerte taux d'erreurs > 55% -> logs-alerts
```

## Répartition du binôme

- **Étudiant 1 (Manar)** : Génération de logs synthétiques, validation JSON Schema et publication dans Redis Streams (`README_partie_redis.md`).
- **Étudiant 2 (Nouhaila)** : Infrastructure Docker Compose, mapping/index template, politique ILM, consumer Redis → Elasticsearch fiable, requêtes d'analyse, dashboard Kibana, alerte et tests d'intégration (`README_partie_elasticsearch.md`).

## Prérequis

- **Python 3.12+** (testé sous Python 3.13)
- **Docker** et **Docker Compose v2** (sous Windows : Docker Desktop ou Docker Engine dans WSL2)
- **Git**

## Installation rapide

```bash
# 1. Cloner le dépôt et se placer sur la branche
git clone https://github.com/apple5factory/LogMonitoring.git
cd LogMonitoring
git checkout feature/Nouhaila-elasticsearch

# 2. Configurer les variables d'environnement
cp .env.example .env

# 3. Créer l'environnement virtuel et installer les dépendances
python -m venv .venv
# Windows PowerShell :
.\.venv\Scripts\Activate.ps1
# Linux / macOS :
# source .venv/bin/activate
pip install -r requirements.txt
```

## Lancement en une commande (Démonstration complète)

- **Windows (PowerShell)** :
  ```powershell
  .\run_demo.ps1
  ```
- **Linux / macOS / WSL (Bash)** :
  ```bash
  ./run_demo.sh
  ```

Ce script unique :
1. Démarre Redis, Elasticsearch et Kibana via `docker compose up -d`.
2. Applique la politique ILM (`ilm_policy.json`) et le template d'index (`elasticsearch_mapping.json`).
3. Provisionne le Data View, les visualisations, le dashboard et la règle d'alerte dans Kibana.
4. Injecte des logs normaux et un jeu d'incident, exécute le consumer en mode `--drain` puis lance les requêtes dans `queries/`.
5. Affiche les URL d'accès.

## Exécution manuelle étape par étape

```bash
# Démarrer les services
docker compose up -d

# Initialiser ILM + Index Template
python -m src.consumer.setup_es

# Initialiser Kibana (Data View + Dashboard + Export .ndjson) et l'alerte
python -m kibana.setup_kibana
python -m kibana.setup_alert

# Lancer le consumer (en continu, Ctrl+C pour arrêter)
python -m src.consumer.redis_consumer

# Dans un autre terminal : produire des logs
python -m src.producer.redis_producer --count 1000 --interval 0

# Simuler un incident (pic ERROR / CRITICAL)
python -m scripts.simulate_incident --count 200

# Exécuter les 5 requêtes d'analyse
python -m queries.run_queries
```

## Tests et Benchmark

```bash
# Lancer tous les tests (unitaires + intégration)
python -m pytest -v

# Benchmark bout en bout (1 000 puis 10 000 événements)
python -m scripts.run_e2e_benchmark --count 1000
python -m scripts.run_e2e_benchmark --count 10000
```

## Accès aux interfaces

| Service | URL | Identifiants |
| :--- | :--- | :--- |
| **Kibana** | http://localhost:5601 | `elastic` / valeur de `ELASTIC_PASSWORD` dans `.env` |
| **Dashboard LogMonitoring** | http://localhost:5601/app/dashboards#/view/dashboard-log-monitoring | idem |
| **Règles d'alerte Kibana** | http://localhost:5601/app/management/insightsAndAlerting/triggersActions/rules | idem |
| **Elasticsearch** | http://localhost:9200 | `elastic` / valeur de `ELASTIC_PASSWORD` dans `.env` |
| **Redis** | `redis://localhost:6380/0` | Conteneur `logmonitoring-redis` |
