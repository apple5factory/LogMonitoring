"""Tests unitaires pour le consumer Redis Streams -> Elasticsearch."""

import json
from unittest.mock import MagicMock

from src.generator.log_generator import generate_log
from src.consumer.redis_consumer import (
    RedisToElasticsearchConsumer,
    compute_index_name,
    parse_and_validate_entry,
)


def test_compute_index_name_uses_utc_date():
    assert compute_index_name("2026-12-30T23:59:59+00:00") == "logs-events-2026.12.30"
    assert compute_index_name("2026-12-30T23:30:00-02:00") == "logs-events-2026.12.31"


def test_parse_and_validate_entry_valid():
    event = generate_log()
    parsed, err = parse_and_validate_entry({"payload": json.dumps(event)})
    assert err is None
    assert parsed == event


def test_parse_and_validate_entry_invalid_json():
    parsed, err = parse_and_validate_entry({"payload": "{not-json"})
    assert parsed is None
    assert "JSON invalide" in err


def test_parse_and_validate_entry_schema_error():
    parsed, err = parse_and_validate_entry({"payload": json.dumps({"event_id": "1"})})
    assert parsed is None
    assert "Non conforme" in err


def test_ensure_consumer_group_ignores_busygroup():
    from redis.exceptions import ResponseError

    mock_redis = MagicMock()
    mock_redis.xgroup_create.side_effect = ResponseError("BUSYGROUP Consumer Group name already exists")
    mock_es = MagicMock()
    mock_es.ping.return_value = True

    consumer = RedisToElasticsearchConsumer(redis_client=mock_redis, es_client=mock_es)
    consumer.ensure_consumer_group()
    mock_redis.xgroup_create.assert_called_once_with(
        "logs:events", "logs-indexer", id="0", mkstream=True
    )


def test_selective_xack_only_for_confirmed_es_docs():
    event_ok = generate_log()
    event_fail = generate_log()

    mock_redis = MagicMock()
    mock_es = MagicMock()
    mock_es.ping.return_value = True
    mock_es.bulk.return_value = {
        "errors": True,
        "items": [
            {"index": {"_id": event_ok["event_id"], "status": 201, "result": "created"}},
            {"index": {"_id": event_fail["event_id"], "status": 400, "error": {"type": "mapper_parsing_exception"}}},
        ],
    }

    consumer = RedisToElasticsearchConsumer(redis_client=mock_redis, es_client=mock_es)
    acked, failed, dlq = consumer._index_batch(
        [
            ("1-0", {"payload": json.dumps(event_ok)}),
            ("2-0", {"payload": json.dumps(event_fail)}),
        ]
    )

    assert (acked, failed, dlq) == (1, 1, 0)
    mock_redis.xack.assert_called_once_with("logs:events", "logs-indexer", "1-0")


def test_invalid_message_sent_to_dead_letter_and_acked():
    mock_redis = MagicMock()
    mock_es = MagicMock()
    mock_es.ping.return_value = True

    consumer = RedisToElasticsearchConsumer(redis_client=mock_redis, es_client=mock_es)
    acked, failed, dlq = consumer._index_batch([("9-0", {"payload": "corrupted"})])

    assert (acked, failed, dlq) == (0, 0, 1)
    mock_redis.xadd.assert_called_once()
    dlq_stream, dlq_fields = mock_redis.xadd.call_args[0]
    assert dlq_stream == "logs:dead-letter"
    assert dlq_fields["original_id"] == "9-0"
    mock_redis.xack.assert_called_once_with("logs:events", "logs-indexer", "9-0")
    mock_es.bulk.assert_not_called()
