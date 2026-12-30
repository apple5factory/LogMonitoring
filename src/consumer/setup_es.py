"""Initialise la politique ILM et le template d'index dans Elasticsearch."""

import json
import os
from pathlib import Path

from dotenv import load_dotenv
from elasticsearch import Elasticsearch

load_dotenv()

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
ILM_POLICY_NAME = "logs-events-ilm-policy"
INDEX_TEMPLATE_NAME = "logs-events-template"


def get_es_client() -> Elasticsearch:
    """Crée un client Elasticsearch configuré depuis les variables d'environnement."""
    es_url = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
    es_user = os.getenv("ELASTIC_USERNAME", "elastic")
    es_password = os.getenv("ELASTIC_PASSWORD", "")

    kwargs = {"hosts": [es_url], "request_timeout": 30}
    if es_password:
        kwargs["basic_auth"] = (es_user, es_password)
    return Elasticsearch(**kwargs)


def setup_ilm_and_template(es: Elasticsearch | None = None) -> dict:
    """Applique ilm_policy.json et elasticsearch_mapping.json puis vérifie leur présence."""
    client = es or get_es_client()

    ilm_path = ROOT_DIR / "ilm_policy.json"
    mapping_path = ROOT_DIR / "elasticsearch_mapping.json"

    with open(ilm_path, encoding="utf-8") as f:
        ilm_body = json.load(f)

    with open(mapping_path, encoding="utf-8") as f:
        template_body = json.load(f)

    client.ilm.put_lifecycle(name=ILM_POLICY_NAME, policy=ilm_body["policy"])
    client.indices.put_index_template(name=INDEX_TEMPLATE_NAME, body=template_body)

    ilm_check = client.ilm.get_lifecycle(name=ILM_POLICY_NAME)
    template_check = client.indices.get_index_template(name=INDEX_TEMPLATE_NAME)

    return {
        "ilm_policy": ILM_POLICY_NAME,
        "ilm_phases": list(ilm_check[ILM_POLICY_NAME]["policy"]["phases"].keys()),
        "index_template": INDEX_TEMPLATE_NAME,
        "index_patterns": template_check["index_templates"][0]["index_template"]["index_patterns"],
    }


if __name__ == "__main__":
    result = setup_ilm_and_template()
    print(json.dumps(result, indent=2, ensure_ascii=False))
