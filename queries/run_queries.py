"""Exécute les requêtes Elasticsearch du dossier queries/ et affiche les résultats."""

import json
from pathlib import Path

from src.consumer.setup_es import get_es_client

QUERIES_DIR = Path(__file__).resolve().parent


def run_all_queries(index_pattern: str = "logs-events-*") -> dict:
    es = get_es_client()
    results = {}

    for query_file in sorted(QUERIES_DIR.glob("*.json")):
        with open(query_file, encoding="utf-8") as f:
            body = json.load(f)
        resp = es.search(index=index_pattern, body=body)
        results[query_file.name] = {
            "took_ms": resp.get("took"),
            "total_hits": resp.get("hits", {}).get("total", {}).get("value", 0),
            "hits_sample": [h["_source"] for h in resp.get("hits", {}).get("hits", [])[:3]],
            "aggregations": resp.get("aggregations", {}),
        }
    return results


if __name__ == "__main__":
    output = run_all_queries()
    for name, data in output.items():
        print(f"=== {name} ===")
        print(json.dumps(data, indent=2, ensure_ascii=False))
