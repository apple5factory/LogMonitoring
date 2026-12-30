# Guide de Soutenance — Projet LogMonitoring (Partie Étudiant 2 : Nouhaila)

Ce guide résume l'essentiel pour présenter et défendre le projet à l'oral de façon claire et structurée.

---

## 1. Parcours d'un événement (de la naissance à l'alerte)

1. **Génération** (`src/generator/log_generator.py`, travail de Manar) : un événement JSON est créé avec un `event_id` unique (UUID v4), un `@timestamp` UTC, un `service`, un `log_type` (`access`, `application`, `system`), un `level`, un `host`, un `message`, et selon le type, `status_code` / `latency_ms` (`null` hors `access`) et `source_ip`.
2. **Validation & Publication** (`src/producer/redis_producer.py`) : le producteur valide l'événement contre `schemas/event.schema.json` puis fait un `XADD` dans le Stream Redis `logs:events` sous le champ `payload`.
3. **Tampon Redis Streams** (`localhost:6380`) : Redis absorbe les pics de charge. Le consumer group `logs-indexer` suit la position de lecture et la liste des messages en attente (PEL).
4. **Consommation fiable** (`src/consumer/redis_consumer.py`) :
   - Au démarrage, le consumer crée le groupe `logs-indexer` (`MKSTREAM`) s'il n'existe pas, puis exécute `XAUTOCLAIM` pour reprendre les éventuels messages non acquittés d'une exécution précédente.
   - Il lit les nouveaux messages par lots (`XREADGROUP`), re-valide chaque JSON (les messages corrompus partent dans `logs:dead-letter` puis sont acquittés).
   - Il calcule l'index quotidien `logs-events-YYYY.MM.DD` à partir de `@timestamp`.
   - Il indexe le lot en bulk dans Elasticsearch en utilisant `event_id` comme `_id` du document.
   - Il inspecte chaque réponse du bulk et n'envoie `XACK` à Redis que pour les documents réellement confirmés (status 2xx).
5. **Stockage & Cycle de vie** (Elasticsearch 8.17.2) : le template `logs-events-template` applique le mapping strict (`keyword`, `date`, `integer`, `ip`, `text`), `0` réplica (nœud unique) et la politique ILM `logs-events-ilm-policy` (`hot` → `warm` à 7j → `delete` à 30j, sans rollover).
6. **Visualisation & Alerte** (Kibana 8.17.2) : le Data View `logs-events-*` alimente le dashboard. La règle d'alerte ES|QL vérifie toutes les minutes si `(ERROR + CRITICAL) / total > 55 %` sur les 5 dernières minutes (seuil choisi au-dessus des ~35–37 % d'erreurs du trafic normal) et écrit un document d'alerte dans l'index `logs-alerts`.

---

## 2. Choix techniques et justifications

- **Pourquoi Redis Streams devant Elasticsearch ?**
  Pour découpler la production de l'indexation : si Elasticsearch redémarre ou ralentit lors d'un pic, Redis met les logs en file d'attente sans perte ni blocage des applications.
- **Pourquoi `_id = event_id` dans Elasticsearch ?**
  Pour l'idempotence (garantie *at-least-once* sans doublon) : si le consumer plante après l'indexation mais avant `XACK`, `XAUTOCLAIM` rejouera le message et Elasticsearch écrasera le même `_id` sans créer de doublon.
- **Pourquoi `XACK` sélectif élément par élément ?**
  Un appel `_bulk` peut réussir partiellement (certains documents en 201, d'autres en erreur). Acquitter tout le lot ferait perdre les documents en échec.
- **Pourquoi une Dead-Letter Queue (`logs:dead-letter`) ?**
  Un message malformé bloquerait indéfiniment la PEL s'il n'était jamais acquitté. L'isoler dans `logs:dead-letter` avant `XACK` protège le pipeline tout en conservant la trace pour audit.
- **Pourquoi des index quotidiens `logs-events-YYYY.MM.DD` sans rollover ?**
  C'est simple, prévisible pour les recherches par période et adapté à un TP à volume modéré ; l'ILM gère ensuite le passage en `warm` (`readonly` + `forcemerge`) puis `delete`.
- **Pourquoi `dynamic: "strict"` dans le mapping ?**
  Pour éviter qu'un champ inattendu ne pollue le mapping ou ne crée un typage dynamique erroné (ex. `ip` interprété en `text`).
- **Pourquoi l'action `.index` dans Kibana Alerting ?**
  Elle est 100 % compatible avec la licence gratuite (Basic) d'Elastic, contrairement à Slack/Email/Webhook, et permet de prouver le déclenchement en requêtant directement `logs-alerts`.

---

## 3. Scénario de démonstration en direct (3 minutes)

1. Lancer `.\run_demo.ps1` (ou montrer que les 3 conteneurs `logmonitoring-redis`, `logmonitoring-elasticsearch`, `logmonitoring-kibana` sont `healthy`).
2. Montrer `python -m pytest -v` (15 tests unitaires + intégration passés).
3. Ouvrir Kibana (`http://localhost:5601`) → **Dashboard LogMonitoring** : montrer les erreurs 5xx par service, la latence p95, les IP suspectes (`192.168.1.200`, `192.168.1.201`).
4. Simuler un incident en direct :
   ```bash
   python -m scripts.simulate_incident --count 200
   python -m src.consumer.redis_consumer --drain
   ```
5. Exécuter `python -m queries.run_queries` pour isoler en quelques secondes la cause racine sur `payment-service` (`Database connection failed during checkout`).
6. Montrer la règle d'alerte déclenchée dans Kibana et le document créé dans `logs-alerts`.

---

## 4. 15 questions probables du professeur (avec réponses)

1. **Pourquoi utiliser `keyword` plutôt que `text` pour `service`, `level` et `event_id` ?**
   `keyword` n'est pas tokenisé : il permet les filtres exacts, le tri et les agrégations (`terms`, `cardinality`). `text` est réservé à `message` pour la recherche plein texte.
2. **Pourquoi `source_ip` est-il typé `ip` et non `keyword` ?**
   Le type `ip` permet des requêtes sur plages CIDR (ex. `192.168.1.0/24`) et un stockage optimisé pour IPv4/IPv6.
3. **Que se passe-t-il si Elasticsearch reçoit un champ inconnu ?**
   Avec `dynamic: "strict"`, Elasticsearch rejette le document (erreur 400). Le consumer ne l'acquitte pas comme un succès normal (ou la validation JSON Schema en amont l'envoie en `logs:dead-letter`).
4. **Comment évitez-vous les doublons si le consumer redémarre brutalement ?**
   En utilisant `event_id` comme `_id` Elasticsearch et `XAUTOCLAIM` au redémarrage : le ré-envoi d'un événement met à jour le même document au lieu d'en créer un second.
5. **Quelle est la différence entre `XREADGROUP ... >` et `XAUTOCLAIM` ?**
   `>` lit uniquement les nouveaux messages jamais délivrés. `XAUTOCLAIM` récupère les messages déjà lus mais non acquittés (`PEL`) dont le temps d'inactivité dépasse le seuil.
6. **Que se passe-t-il si Redis ou Elasticsearch tombe pendant l'exécution ?**
   Le consumer attrape les exceptions réseau (`RedisError`, `TransportError`), réinitialise les connexions et attend avec un backoff exponentiel (`1s` → `30s`) avant de reprendre automatiquement.
7. **Pourquoi `number_of_replicas: 0` ?**
   Notre cluster Docker local n'a qu'un seul nœud (`single-node`). Avec `1` réplica, le cluster resterait en état `yellow` car un réplica ne peut pas être alloué sur le même nœud que le shard primaire.
8. **Pourquoi la priorité du template est-elle à `500` ?**
   Elasticsearch 8 inclut un template natif `logs` (`logs-*-*`) avec une priorité de `100`. Une priorité supérieure (`500`) est obligatoire pour éviter un conflit de priorité à la création.
9. **Comment fonctionne votre politique ILM sans rollover ?**
   Le consumer route chaque log vers `logs-events-YYYY.MM.DD`. L'ILM surveille l'âge de chaque index quotidien : `hot` à `0ms`, `warm` à `7d` (`readonly` + `forcemerge`), `delete` à `30d`.
10. **À quoi sert la clé `KIBANA_ENCRYPTION_KEY` ?**
    Kibana exige une clé d'au moins 32 caractères pour chiffrer les connecteurs, règles d'alerte et objets sauvegardés sensibles (`xpack.encryptedSavedObjects`).
11. **Pourquoi le dashboard est-il exporté en `.ndjson` alors qu'il est créé par script ?**
    Pour garantir la portabilité et la reproductibilité : on peut le réimporter directement dans n'importe quel autre Kibana via l'interface ou l'API `_import`.
12. **Comment mesurez-vous le p95 de latence dans Elasticsearch ?**
    Avec l'agrégation `percentiles` (`"percents": [95]`) sur le champ `latency_ms`, filtrée sur `log_type: "access"` (car `latency_ms` vaut `null` pour `application` et `system`).
13. **Comment détectez-vous les IP suspectes ?**
    Dans le générateur, seules les IP suspectes (`192.168.1.200` et `192.168.1.201`) produisent les codes HTTP `401` et `403`. On filtre donc sur `status_code` dans `[401, 403]`, puis on agrège par `terms` sur `source_ip` : seules ces deux IP ressortent.
14. **Comment votre alerte calcule-t-elle le taux d'erreurs > 55 % ?**
    La règle `.es-query` exécute une requête **ES|QL** sur `logs-events-*` sur les 5 dernières minutes (`STATS total = COUNT(*), errors = COUNT(*) WHERE level IN ("ERROR", "CRITICAL")`, puis `EVAL error_rate_pct = ROUND((errors * 100.0) / total, 2)`). Elle déclenche l'action `.index` vers `logs-alerts` dès que `error_rate_pct > 55` (seuil supérieur aux ~35–37 % d'erreurs du trafic normal).
15. **Quelle est la limite principale de ce pipeline en production ?**
    Un seul nœud Elasticsearch sans réplica (pas de haute disponibilité matérielle) et un seul consumer Python (qu'on peut toutefois scaler horizontalement en ajoutant d'autres consumers dans le même groupe `logs-indexer`).
