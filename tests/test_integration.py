"""Tests d'intégration bout en bout avec Redis et Elasticsearch réels."""

import json
import uuid

import pytest
import redis

from src.consumer.redis_consumer import RedisToElasticsearchConsumer
from src.consumer.setup_es import get_es_client, setup_ilm_and_template
from src.generator.log_generator import generate_log


@pytest.fixture
def integration_env():
    r = redis.Redis.from_url("redis://localhost:6380/0", decode_responses=True)
    es = get_es_client()
    r.ping()
    assert es.ping()
    setup_ilm_and_template(es)

    suffix = uuid.uuid4().hex[:8]
    stream = f"logs:test:{suffix}"
    dlq = f"logs:dlq:{suffix}"
    group = f"group-{suffix}"
    test_date = "2099-01-15T12:00:00+00:00"
    test_index = "logs-events-2099.01.15"

    yield r, es, stream, dlq, group, test_date, test_index

    r.delete(stream, dlq)
    if es.indices.exists(index=test_index):
        es.indices.delete(index=test_index)


def test_integration_index_ack_dedup_dlq_and_search(integration_env):
    r, es, stream, dlq, group, test_date, test_index = integration_env

    ev1 = generate_log()
    ev1["@timestamp"] = test_date
    ev1["service"] = "payment-service"
    ev1["level"] = "ERROR"

    ev2 = generate_log()
    ev2["@timestamp"] = test_date

    # Publier ev1 deux fois (même event_id) + ev2 + 1 message invalide
    r.xadd(stream, {"payload": json.dumps(ev1)})
    r.xadd(stream, {"payload": json.dumps(ev1)})
    r.xadd(stream, {"payload": json.dumps(ev2)})
    r.xadd(stream, {"payload": "{invalid-json"})

    consumer = RedisToElasticsearchConsumer(
        redis_client=r,
        es_client=es,
        stream=stream,
        dead_letter_stream=dlq,
        group=group,
        consumer_name="test-consumer",
        batch_size=50,
        block_ms=200,
    )
    consumer.ensure_consumer_group()
    acked, failed, dlq_count = consumer.process_once()

    assert acked == 3
    assert failed == 0
    assert dlq_count == 1
    assert r.xlen(dlq) == 1
    assert r.xpending(stream, group)["pending"] == 0

    es.indices.refresh(index=test_index)
    count_resp = es.count(index=test_index)
    # ev1 dédupliqué + ev2 = 2 documents distincts
    assert count_resp["count"] == 2

    search_resp = es.search(
        index=test_index,
        query={"bool": {"filter": [{"term": {"event_id": ev1["event_id"]}}]}},
    )
    assert search_resp["hits"]["total"]["value"] == 1
    assert search_resp["hits"]["hits"][0]["_source"]["service"] == "payment-service"


def test_integration_crash_recovery_with_xautoclaim(integration_env):
    r, es, stream, dlq, group, test_date, test_index = integration_env

    ev = generate_log()
    ev["@timestamp"] = test_date
    r.xadd(stream, {"payload": json.dumps(ev)})

    r.xgroup_create(stream, group, id="0", mkstream=True)
    # Simuler un consumer qui lit le message puis plante avant XACK
    r.xreadgroup(groupname=group, consumername="crashed-consumer", streams={stream: ">"}, count=1)
    assert r.xpending(stream, group)["pending"] == 1

    # Nouveau consumer qui démarre et reprend les messages en attente via XAUTOCLAIM
    consumer = RedisToElasticsearchConsumer(
        redis_client=r,
        es_client=es,
        stream=stream,
        dead_letter_stream=dlq,
        group=group,
        consumer_name="recovery-consumer",
        claim_idle_ms=0,
    )
    acked, failed, dlq_count = consumer.reclaim_pending(min_idle_ms=0)

    assert (acked, failed, dlq_count) == (1, 0, 0)
    assert r.xpending(stream, group)["pending"] == 0

    es.indices.refresh(index=test_index)
    assert es.exists(index=test_index, id=ev["event_id"])
