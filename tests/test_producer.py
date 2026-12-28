import json
from unittest.mock import Mock

import pytest

from src.generator.log_generator import generate_log
from src.producer.redis_producer import publish_event


def test_publish_event_sends_log_to_redis():
    client = Mock()
    client.xadd.return_value = "123456789-0"

    event = generate_log()
    message_id = publish_event(client, event)

    assert message_id == "123456789-0"
    client.xadd.assert_called_once()

    args, kwargs = client.xadd.call_args

    assert args[0] == "logs:events"

    payload = json.loads(args[1]["payload"])
    assert payload == event


def test_invalid_event_is_rejected():
    client = Mock()

    with pytest.raises(ValueError):
        publish_event(client, {})

    client.xadd.assert_not_called()