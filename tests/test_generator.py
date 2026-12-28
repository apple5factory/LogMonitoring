import json
import uuid
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from src.generator.log_generator import generate_log

SCHEMA_PATH = (
    Path(__file__).resolve().parent.parent
    / "schemas"
    / "event.schema.json"
)

with open(SCHEMA_PATH, encoding="utf-8-sig") as file:
    SCHEMA = json.load(file)

validator = Draft202012Validator(
    SCHEMA,
    format_checker=FormatChecker()
)


def test_generated_log_is_valid():
    event = generate_log()
    errors = list(validator.iter_errors(event))
    assert errors == []


def test_event_id_is_valid_uuid():
    event = generate_log()
    uuid.UUID(event["event_id"])


def test_generated_logs_have_unique_ids():
    events = [generate_log() for _ in range(100)]
    ids = [event["event_id"] for event in events]
    assert len(ids) == len(set(ids))


def test_log_type_is_valid():
    event = generate_log()
    assert event["log_type"] in [
        "access", "application", "system"
    ]