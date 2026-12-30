# Partie Étudiant 2 (Nouhaila) — Consumer, Elasticsearch, Kibana & Alerting

Ce document détaille l'architecture et l'implémentation de la partie aval du pipeline **LogMonitoring**.

---

## 1. Infrastructure Docker Compose (`docker-compose.yml`)

- **Redis (`redis:7-alpine`)** : conteneur `logmonitoring-redis`, port `6380:6379`, persistance AOF (`--appendonly yes`), healthcheck `redis-cli ping`.
- **Elasticsearch (`docker.elastic.co/elasticsearch/elasticsearch:8.17.2`)** : conteneur `logmonitoring-elasticsearch`, nœud unique (`discovery.type=single-node`), sécurité activée (`xpack.security.enabled=true`), HTTP sans TLS en local (`xpack.security.http.ssl.enabled=false`), mémoire JVM bornée (`-Xms768m -Xmx768m`, `mem_limit: 1536m`), mot de passe dans `.env` (`ELASTIC_PASSWORD`).
- **Init (`es-setup`)** : configure automatiquement le mot de passe de `kibana_system` via l'API `_security` dès qu'Elasticsearch est `healthy`.
- **Kibana (`docker.elastic.co/kibana/kibana:8.17.2`)** : conteneur `logmonitoring-kibana`, même version exacte qu'Elasticsearch (`8.17.2`), clé de chiffrement 32+ caractères (`KIBANA_ENCRYPTION_KEY`) pour les alertes et objets sauvegardés, `mem_limit: 1536m`.

---

## 2. Mapping et Index Template (`elasticsearch_mapping.json`)

Le template `logs-events-template` s'applique à tous les index `logs-events-*` avec une priorité de `500` (supérieure au template natif `logs` d'Elasticsearch 8 à priorité `100`), `number_of_shards: 1`, `number_of_replicas: 0` et `dynamic: "strict"`.

| Champ | Type Elasticsearch | Usage |
| :--- | :--- | :--- |
| `event_id` | `keyword` | Identifiant unique UUID, utilisé aussi comme `_id` |
| `@timestamp` | `date` | Horodatage UTC, base des séries temporelles et de l'index quotidien |
| `service` | `keyword` | Agrégation et filtrage par microservice |
| `log_type` | `keyword` | `access`, `application` ou `system` |
| `level` | `keyword` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `host` | `keyword` | Serveur émetteur |
| `message` | `text` (+ sous-champ `.keyword`) | Recherche plein texte et agrégation exacte |
| `status_code` | `integer` | Code HTTP (`null` hors logs `access`) |
| `latency_ms` | `integer` | Latence en ms (`null` hors logs `access`) |
| `source_ip` | `ip` | Adresse IPv4/IPv6 pour détection d'IP suspectes et requêtes CIDR |

---

## 3. Politique ILM (`ilm_policy.json`)

Les index sont créés quotidiennement par le consumer sous la forme `logs-events-YYYY.MM.DD` d'après la date UTC de `@timestamp`, **sans rollover** :

- **Phase `hot`** (`min_age: 0ms`) : priorité d'index `100` (indexation et requêtes temps réel).
- **Phase `warm`** (`min_age: 7d`) : priorité `50`, passage en lecture seule (`readonly`) et `forcemerge` à `1` segment pour réduire l'empreinte disque.
- **Phase `delete`** (`min_age: 30d`) : suppression automatique de l'index.

Application et vérification automatisées par `python -m src.consumer.setup_es`.

---

## 4. Consumer Redis → Elasticsearch (`src/consumer/redis_consumer.py`)

- **Consumer Group** : `XGROUP CREATE logs:events logs-indexer 0 MKSTREAM` (ignore `BUSYGROUP` si déjà existant).
- **Validation** : désérialisation du champ `payload` et validation avec `schemas/event.schema.json` (`Draft202012Validator`).
- **Dead-Letter Queue** : tout message invalide (payload manquant, JSON corrompu, non-conforme au schéma) est publié dans `logs:dead-letter` avec la raison de l'erreur puis acquitté (`XACK`).
- **Indexation bulk idempotente** : envoi par lots via `es.bulk()` avec `_id = event_id` et `_index = logs-events-YYYY.MM.DD` — garantit l'absence de doublons en cas de relecture.
- **Acquittement sélectif (`XACK`)** : chaque élément de `response["items"]` est inspecté ; seuls les messages confirmés (`status` 2xx et sans `error`) sont acquittés.
- **Reprise après panne (`XAUTOCLAIM`)** : exécutée immédiatement au démarrage (`min_idle_time=0`) puis périodiquement (`claim_interval_s`) pour reprendre les messages restés en PEL (`Pending Entries List`).
- **Tolérance aux pannes** : reconnexion automatique avec backoff exponentiel (`1s` → `30s`) si Redis ou Elasticsearch devient indisponible.

---

## 5. Requêtes d'analyse (`queries/`)

Exécutables et vérifiables via `python -m queries.run_queries` :

1. `01_errors_5xx_by_service.json` : erreurs HTTP `500..599` agrégées par `service` et `status_code`.
2. `02_latency_p95_by_service.json` : percentiles de latence (`p50`, `p95`, `p99`) et moyenne par `service` sur les logs `access`.
3. `03_suspicious_ips.json` : top `source_ip` générant les codes HTTP `401` et `403` (produits uniquement par les IP suspectes dans le générateur) avec détail des codes et services.
4. `04_error_rate_over_time.json` : `date_histogram` sur `@timestamp` avec `bucket_script` calculant `(ERROR + CRITICAL) * 100 / total`.
5. `05_incident_root_cause.json` : recherche ciblée par `service`, fenêtre `@timestamp` et `level` (`ERROR`, `CRITICAL`) triée par date décroissante.

---

## 6. Kibana & Alerting (`kibana/`)

- **`kibana/setup_kibana.py`** : crée via API REST le Data View `logs-events-dv` (`logs-events-*`), 5 visualisations (erreurs 5xx, latence p95, série temporelle par niveau, top IP en erreur, répartition par niveau), le dashboard `dashboard-log-monitoring`, puis exporte l'ensemble dans `kibana/logmonitoring_dashboard.ndjson`.
- **`kibana/setup_alert.py`** : crée un connecteur `.index` (index cible `logs-alerts`, compatible licence Basic gratuite) et la règle Elasticsearch query (`.es-query` en **ES|QL**) calculant `(ERROR + CRITICAL) * 100.0 / total > ALERT_ERROR_RATE_THRESHOLD` (`55 %` par défaut, le trafic normal générant ~35–37 % d'erreurs) sur une fenêtre glissante de 5 minutes, évaluée toutes les minutes.
- **`scripts/simulate_incident.py`** : génère un pic d'erreurs `ERROR`/`CRITICAL` (`--count 200` par défaut en démo) sur `payment-service` et `500`/`503` sur `api-service` pour dépasser le seuil de 55 % et déclencher l'alerte.
