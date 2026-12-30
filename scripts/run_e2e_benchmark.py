"""Benchmark bout en bout : producteur -> Redis Streams -> consumer -> Elasticsearch."""

import argparse
import json
import time

from src.consumer.redis_consumer import RedisToElasticsearchConsumer
from src.consumer.setup_es import get_es_client, setup_ilm_and_template
from src.generator.log_generator import generate_log
from src.producer.redis_client import get_redis_client
from src.producer.redis_producer import STREAM


def run_benchmark(count: int) -> dict:
    r = get_redis_client()
    es = get_es_client()
    setup_ilm_and_template(es)

    # Comptage initial dans ES pour mesurer exactement l'apport du run
    es.indices.refresh(index="logs-events-*")
    initial_es_count = es.count(index="logs-events-*")["count"]

    sent_ids: set[str] = set()
    t0 = time.perf_counter()

    # Publication par pipeline Redis pour soutenir 10 000+ événements rapidement
    pipe = r.pipeline(transaction=False)
    for i in range(1, count + 1):
        ev = generate_log()
        sent_ids.add(ev["event_id"])
        pipe.xadd(STREAM, {"payload": json.dumps(ev)})
        if i % 500 == 0 or i == count:
            pipe.execute()

    t_produce = time.perf_counter() - t0

    consumer = RedisToElasticsearchConsumer(
        redis_client=r,
        es_client=es,
        batch_size=500,
        block_ms=500,
    )
    t1 = time.perf_counter()
    consumer.run(max_idle_cycles=2)
    t_consume = time.perf_counter() - t1

    es.indices.refresh(index="logs-events-*")
    final_es_count = es.count(index="logs-events-*")["count"]

    # Vérifier la présence exacte de tous les event_id distincts envoyés via terms/cardinality
    card_resp = es.search(
        index="logs-events-*",
        size=0,
        aggs={"distinct_events": {"cardinality": {"field": "event_id", "precision_threshold": 40000}}},
    )
    distinct_indexed = card_resp["aggregations"]["distinct_events"]["value"]

    pending_info = r.xpending(STREAM, consumer.group)

    return {
        "events_sent": count,
        "distinct_event_ids_sent": len(sent_ids),
        "produce_seconds": round(t_produce, 3),
        "consume_seconds": round(t_consume, 3),
        "throughput_eps": round(count / max(t_consume, 0.001), 1),
        "es_count_before": initial_es_count,
        "es_count_after": final_es_count,
        "es_delta": final_es_count - initial_es_count,
        "distinct_indexed_approx": distinct_indexed,
        "redis_pending_after": pending_info["pending"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    print(json.dumps(run_benchmark(args.count), indent=2))
