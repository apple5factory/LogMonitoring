"""Configure le connecteur Index et la règle d'alerte ES|QL taux d'erreurs > 55% dans Kibana."""

import json
import os

import requests
from dotenv import load_dotenv

load_dotenv()

KIBANA_URL = os.getenv("KIBANA_URL", "http://localhost:5601").rstrip("/")
ELASTIC_USERNAME = os.getenv("ELASTIC_USERNAME", "elastic")
ELASTIC_PASSWORD = os.getenv("ELASTIC_PASSWORD", "")
THRESHOLD_PCT = float(os.getenv("ALERT_ERROR_RATE_THRESHOLD", "55"))

CONNECTOR_NAME = "LogMonitoring Alerts Index"
RULE_ID = "logmonitoring-high-error-rate-rule"


def _headers() -> dict[str, str]:
    return {"kbn-xsrf": "true", "Content-Type": "application/json"}


def _auth() -> tuple[str, str]:
    return (ELASTIC_USERNAME, ELASTIC_PASSWORD)


def build_esql_query(threshold_pct: float = THRESHOLD_PCT) -> str:
    """Construit la requête ES|QL calculant (ERROR + CRITICAL) / total > seuil sur 5 min."""
    return (
        "FROM logs-events-*\n"
        "| WHERE @timestamp >= NOW() - 5 minutes\n"
        '| STATS total = COUNT(*), errors = COUNT(*) WHERE level IN ("ERROR", "CRITICAL")\n'
        "| EVAL error_rate_pct = ROUND((errors * 100.0) / total, 2)\n"
        f"| WHERE total > 0 AND error_rate_pct > {threshold_pct}"
    )


def upsert_index_connector() -> dict:
    payload = {
        "name": CONNECTOR_NAME,
        "connector_type_id": ".index",
        "config": {
            "index": "logs-alerts",
            "refresh": True,
        },
        "secrets": {},
    }
    list_resp = requests.get(
        f"{KIBANA_URL}/api/actions/connectors",
        headers=_headers(),
        auth=_auth(),
        timeout=15,
    )
    list_resp.raise_for_status()
    existing = next((c for c in list_resp.json() if c.get("name") == CONNECTOR_NAME), None)

    if existing:
        conn_id = existing["id"]
        resp = requests.put(
            f"{KIBANA_URL}/api/actions/connector/{conn_id}",
            headers=_headers(),
            auth=_auth(),
            json={"name": payload["name"], "config": payload["config"], "secrets": {}},
            timeout=15,
        )
    else:
        resp = requests.post(
            f"{KIBANA_URL}/api/actions/connector",
            headers=_headers(),
            auth=_auth(),
            json=payload,
            timeout=15,
        )
    if not resp.ok:
        raise RuntimeError(f"Erreur connecteur ({resp.status_code}): {resp.text}")
    return resp.json()


def upsert_error_rate_rule(connector_id: str, threshold_pct: float = THRESHOLD_PCT) -> dict:
    esql_query = build_esql_query(threshold_pct=threshold_pct)
    rule_payload = {
        "name": f"Taux d'erreurs (ERROR + CRITICAL) > {threshold_pct:.0f}% sur 5 minutes",
        "tags": ["logmonitoring", "error-rate", "esql"],
        "consumer": "alerts",
        "rule_type_id": ".es-query",
        "schedule": {"interval": "1m"},
        "notify_when": "onActionGroupChange",
        "params": {
            "searchType": "esqlQuery",
            "esqlQuery": json.dumps({"esql": esql_query}),
            "timeWindowSize": 5,
            "timeWindowUnit": "m",
            "timeField": "@timestamp",
            "threshold": [0],
            "thresholdComparator": ">",
            "size": 5,
        },
        "actions": [
            {
                "id": connector_id,
                "group": "query matched",
                "params": {
                    "documents": [
                        {
                            "@timestamp": "{{context.date}}",
                            "rule_name": "{{rule.name}}",
                            "alert_conditions": "{{context.conditions}}",
                            "matched_rows": "{{context.value}}",
                            "threshold_pct": threshold_pct,
                            "message": "{{context.message}}",
                        }
                    ]
                },
            }
        ],
    }

    get_resp = requests.get(
        f"{KIBANA_URL}/api/alerting/rule/{RULE_ID}",
        headers=_headers(),
        auth=_auth(),
        timeout=15,
    )
    if get_resp.status_code == 200:
        existing_rule = get_resp.json()
        if existing_rule.get("rule_type_id") != ".es-query":
            del_resp = requests.delete(
                f"{KIBANA_URL}/api/alerting/rule/{RULE_ID}",
                headers=_headers(),
                auth=_auth(),
                timeout=15,
            )
            del_resp.raise_for_status()
            resp = requests.post(
                f"{KIBANA_URL}/api/alerting/rule/{RULE_ID}",
                headers=_headers(),
                auth=_auth(),
                json=rule_payload,
                timeout=15,
            )
        else:
            put_payload = {
                k: v for k, v in rule_payload.items() if k not in ("rule_type_id", "consumer")
            }
            resp = requests.put(
                f"{KIBANA_URL}/api/alerting/rule/{RULE_ID}",
                headers=_headers(),
                auth=_auth(),
                json=put_payload,
                timeout=15,
            )
    else:
        resp = requests.post(
            f"{KIBANA_URL}/api/alerting/rule/{RULE_ID}",
            headers=_headers(),
            auth=_auth(),
            json=rule_payload,
            timeout=15,
        )

    if not resp.ok:
        raise RuntimeError(f"Erreur règle ({resp.status_code}): {resp.text}")
    return resp.json()


def setup_alert(threshold_pct: float = THRESHOLD_PCT) -> dict:
    connector = upsert_index_connector()
    rule = upsert_error_rate_rule(connector_id=connector["id"], threshold_pct=threshold_pct)
    return {
        "connector_id": connector.get("id"),
        "rule_id": rule.get("id"),
        "rule_type_id": rule.get("rule_type_id"),
        "rule_name": rule.get("name"),
        "enabled": rule.get("enabled"),
        "threshold_pct": threshold_pct,
        "esql_query": rule.get("params", {}).get("esqlQuery"),
    }


if __name__ == "__main__":
    print(json.dumps(setup_alert(), indent=2, ensure_ascii=False))
