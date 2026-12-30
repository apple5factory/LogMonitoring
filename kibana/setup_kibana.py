"""Provisionne Data View, visualisations et dashboard dans Kibana puis exporte en .ndjson."""

import json
import os
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

KIBANA_URL = os.getenv("KIBANA_URL", "http://localhost:5601").rstrip("/")
ELASTIC_USERNAME = os.getenv("ELASTIC_USERNAME", "elastic")
ELASTIC_PASSWORD = os.getenv("ELASTIC_PASSWORD", "")

DATA_VIEW_ID = "logs-events-dv"
DASHBOARD_ID = "dashboard-log-monitoring"
EXPORT_PATH = Path(__file__).resolve().parent / "logmonitoring_dashboard.ndjson"


def _headers() -> dict[str, str]:
    return {"kbn-xsrf": "true", "Content-Type": "application/json"}


def _auth() -> tuple[str, str]:
    return (ELASTIC_USERNAME, ELASTIC_PASSWORD)


def wait_for_kibana(timeout_s: int = 120) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            resp = requests.get(f"{KIBANA_URL}/api/status", auth=_auth(), timeout=5)
            if resp.status_code == 200:
                overall = resp.json().get("status", {}).get("overall", {}).get("level")
                if overall in ("available", "degraded"):
                    return
        except requests.RequestException:
            pass
        time.sleep(3)
    raise TimeoutError(f"Kibana indisponible après {timeout_s}s sur {KIBANA_URL}")


def create_data_view() -> dict:
    payload = {
        "data_view": {
            "id": DATA_VIEW_ID,
            "title": "logs-events-*",
            "name": "LogMonitoring Events",
            "timeFieldName": "@timestamp",
        },
        "override": True,
    }
    resp = requests.post(
        f"{KIBANA_URL}/api/data_views/data_view",
        headers=_headers(),
        auth=_auth(),
        json=payload,
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()


def _upsert_saved_object(obj_type: str, obj_id: str, attributes: dict, references: list) -> dict:
    resp = requests.post(
        f"{KIBANA_URL}/api/saved_objects/{obj_type}/{obj_id}?overwrite=true",
        headers=_headers(),
        auth=_auth(),
        json={"attributes": attributes, "references": references},
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()


def create_visualizations_and_dashboard() -> list[str]:
    dv_ref = [
        {
            "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
            "type": "index-pattern",
            "id": DATA_VIEW_ID,
        }
    ]

    visualizations = [
        {
            "id": "viz-errors-5xx-by-service",
            "title": "Erreurs 5xx par service",
            "visState": {
                "title": "Erreurs 5xx par service",
                "type": "histogram",
                "aggs": [
                    {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
                    {
                        "id": "2",
                        "enabled": True,
                        "type": "terms",
                        "params": {"field": "service", "orderBy": "_term", "order": "asc", "size": 10},
                        "schema": "segment",
                    },
                ],
                "params": {"type": "histogram", "addLegend": True, "addTooltip": True},
            },
            "query": "status_code >= 500 and status_code <= 599",
        },
        {
            "id": "viz-latency-p95-by-service",
            "title": "Latence p95 par service (ms)",
            "visState": {
                "title": "Latence p95 par service (ms)",
                "type": "histogram",
                "aggs": [
                    {
                        "id": "1",
                        "enabled": True,
                        "type": "percentiles",
                        "params": {"field": "latency_ms", "percents": [95]},
                        "schema": "metric",
                    },
                    {
                        "id": "2",
                        "enabled": True,
                        "type": "terms",
                        "params": {"field": "service", "orderBy": "_term", "order": "asc", "size": 10},
                        "schema": "segment",
                    },
                ],
                "params": {"type": "histogram", "addLegend": True, "addTooltip": True},
            },
            "query": "log_type: \"access\"",
        },
        {
            "id": "viz-logs-over-time-by-level",
            "title": "Volume et niveaux de logs dans le temps",
            "visState": {
                "title": "Volume et niveaux de logs dans le temps",
                "type": "line",
                "aggs": [
                    {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
                    {
                        "id": "2",
                        "enabled": True,
                        "type": "date_histogram",
                        "params": {"field": "@timestamp", "interval": "auto"},
                        "schema": "segment",
                    },
                    {
                        "id": "3",
                        "enabled": True,
                        "type": "terms",
                        "params": {"field": "level", "orderBy": "1", "order": "desc", "size": 10},
                        "schema": "group",
                    },
                ],
                "params": {"type": "line", "addLegend": True, "addTooltip": True},
            },
            "query": "",
        },
        {
            "id": "viz-suspicious-ips",
            "title": "Top IP suspectes (codes 401 / 403)",
            "visState": {
                "title": "Top IP suspectes (codes 401 / 403)",
                "type": "table",
                "aggs": [
                    {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
                    {
                        "id": "2",
                        "enabled": True,
                        "type": "terms",
                        "params": {"field": "source_ip", "orderBy": "1", "order": "desc", "size": 10},
                        "schema": "bucket",
                    },
                ],
                "params": {"perPage": 10, "showPartialRows": False, "showTotal": True},
            },
            "query": "status_code: (401 or 403)",
        },
        {
            "id": "viz-logs-by-level",
            "title": "Répartition par niveau de gravité",
            "visState": {
                "title": "Répartition par niveau de gravité",
                "type": "pie",
                "aggs": [
                    {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
                    {
                        "id": "2",
                        "enabled": True,
                        "type": "terms",
                        "params": {"field": "level", "orderBy": "1", "order": "desc", "size": 10},
                        "schema": "segment",
                    },
                ],
                "params": {"type": "pie", "isDonut": True, "addLegend": True, "addTooltip": True},
            },
            "query": "",
        },
    ]

    created_ids = []
    for viz in visualizations:
        search_source = {
            "query": {"query": viz["query"], "language": "kuery"},
            "filter": [],
            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
        }
        attrs = {
            "title": viz["title"],
            "visState": json.dumps(viz["visState"]),
            "uiStateJSON": "{}",
            "description": f"Visualisation {viz['title']} pour LogMonitoring",
            "version": 1,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(search_source)},
        }
        _upsert_saved_object("visualization", viz["id"], attrs, dv_ref)
        created_ids.append(viz["id"])

    panels = [
        {"version": "8.17.2", "type": "visualization", "gridData": {"x": 0, "y": 0, "w": 24, "h": 15, "i": "1"}, "panelIndex": "1", "embeddableConfig": {}, "panelRefName": "panel_1"},
        {"version": "8.17.2", "type": "visualization", "gridData": {"x": 24, "y": 0, "w": 24, "h": 15, "i": "2"}, "panelIndex": "2", "embeddableConfig": {}, "panelRefName": "panel_2"},
        {"version": "8.17.2", "type": "visualization", "gridData": {"x": 0, "y": 15, "w": 48, "h": 15, "i": "3"}, "panelIndex": "3", "embeddableConfig": {}, "panelRefName": "panel_3"},
        {"version": "8.17.2", "type": "visualization", "gridData": {"x": 0, "y": 30, "w": 24, "h": 15, "i": "4"}, "panelIndex": "4", "embeddableConfig": {}, "panelRefName": "panel_4"},
        {"version": "8.17.2", "type": "visualization", "gridData": {"x": 24, "y": 30, "w": 24, "h": 15, "i": "5"}, "panelIndex": "5", "embeddableConfig": {}, "panelRefName": "panel_5"},
    ]
    panel_refs = [
        {"name": f"panel_{idx + 1}", "type": "visualization", "id": viz_id}
        for idx, viz_id in enumerate(created_ids)
    ]
    dashboard_attrs = {
        "title": "LogMonitoring - Supervision des Logs",
        "hits": 0,
        "description": "Dashboard principal de supervision des logs (erreurs 5xx, latence p95, IP suspectes, niveaux)",
        "panelsJSON": json.dumps(panels),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
        "version": 1,
        "timeRestore": False,
        "kibanaSavedObjectMeta": {
            "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})
        },
    }
    _upsert_saved_object("dashboard", DASHBOARD_ID, dashboard_attrs, panel_refs)
    return created_ids


def export_saved_objects() -> Path:
    objects_to_export = [
        {"type": "index-pattern", "id": DATA_VIEW_ID},
        {"type": "dashboard", "id": DASHBOARD_ID},
    ]
    resp = requests.post(
        f"{KIBANA_URL}/api/saved_objects/_export",
        headers=_headers(),
        auth=_auth(),
        json={"objects": objects_to_export, "includeReferencesDeep": True},
        timeout=30,
    )
    resp.raise_for_status()
    EXPORT_PATH.write_bytes(resp.content)
    return EXPORT_PATH


def setup_kibana() -> dict:
    wait_for_kibana()
    create_data_view()
    viz_ids = create_visualizations_and_dashboard()
    ndjson_path = export_saved_objects()
    return {
        "kibana_url": KIBANA_URL,
        "data_view_id": DATA_VIEW_ID,
        "visualizations": viz_ids,
        "dashboard_id": DASHBOARD_ID,
        "export_file": str(ndjson_path),
    }


if __name__ == "__main__":
    print(json.dumps(setup_kibana(), indent=2, ensure_ascii=False))
