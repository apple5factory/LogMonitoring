"""Consumer Redis Streams vers Elasticsearch avec garantie de livraison et reprise."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis
from dotenv import load_dotenv
from elasticsearch import Elasticsearch
from elasticsearch.exceptions import TransportError as ESTransportError
from jsonschema import Draft202012Validator, FormatChecker
from redis.exceptions import RedisError, ResponseError

from src.consumer.setup_es import get_es_client

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("redis_consumer")

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
SCHEMA_PATH = ROOT_DIR / "schemas" / "event.schema.json"

with open(SCHEMA_PATH, encoding="utf-8-sig") as _schema_file:
    EVENT_SCHEMA = json.load(_schema_file)

EVENT_VALIDATOR = Draft202012Validator(
    EVENT_SCHEMA,
    format_checker=FormatChecker(),
)


def compute_index_name(timestamp_str: str, prefix: str = "logs-events") -> str:
    """Calcule le nom d'index quotidien logs-events-YYYY.MM.DD à partir de @timestamp."""
    normalized = timestamp_str.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return f"{prefix}-{dt.strftime('%Y.%m.%d')}"


def parse_and_validate_entry(fields: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    """Désérialise et valide le champ payload d'un message Redis Stream."""
    raw_payload = fields.get("payload")
    if not isinstance(raw_payload, str) or not raw_payload.strip():
        return None, "Champ 'payload' manquant ou vide"

    try:
        event = json.loads(raw_payload)
    except json.JSONDecodeError as exc:
        return None, f"JSON invalide : {exc}"

    if not isinstance(event, dict):
        return None, "Le payload JSON doit être un objet"

    errors = list(EVENT_VALIDATOR.iter_errors(event))
    if errors:
        return None, f"Non conforme au schéma : {errors[0].message}"

    try:
        compute_index_name(event["@timestamp"])
    except (ValueError, KeyError) as exc:
        return None, f"Timestamp invalide : {exc}"

    return event, None


class RedisToElasticsearchConsumer:
    """Lit Redis Streams par consumer group, indexe en bulk dans ES et gère DLQ/reprise."""

    def __init__(
        self,
        redis_client: redis.Redis | None = None,
        es_client: Elasticsearch | None = None,
        stream: str | None = None,
        dead_letter_stream: str | None = None,
        group: str | None = None,
        consumer_name: str | None = None,
        batch_size: int = 200,
        block_ms: int = 2000,
        claim_idle_ms: int = 10000,
        claim_interval_s: float = 15.0,
        backoff_initial_s: float = 1.0,
        backoff_max_s: float = 30.0,
    ) -> None:
        self.redis_url = os.getenv("REDIS_URL", "redis://localhost:6380/0")
        self.stream = stream or os.getenv("REDIS_STREAM", "logs:events")
        self.dead_letter_stream = dead_letter_stream or os.getenv(
            "REDIS_DEAD_LETTER_STREAM", "logs:dead-letter"
        )
        self.group = group or os.getenv("REDIS_CONSUMER_GROUP", "logs-indexer")
        self.consumer_name = consumer_name or os.getenv(
            "REDIS_CONSUMER_NAME", "elasticsearch-consumer"
        )
        self.batch_size = batch_size
        self.block_ms = block_ms
        self.claim_idle_ms = claim_idle_ms
        self.claim_interval_s = claim_interval_s
        self.backoff_initial_s = backoff_initial_s
        self.backoff_max_s = backoff_max_s

        self.redis_client = redis_client
        self.es_client = es_client
        self._running = True
        self._last_claim_ts = 0.0

    def stop(self) -> None:
        """Demande l'arrêt propre de la boucle principale."""
        self._running = False

    def _ensure_redis(self) -> redis.Redis:
        if self.redis_client is None:
            self.redis_client = redis.Redis.from_url(
                self.redis_url,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=10,
            )
        self.redis_client.ping()
        return self.redis_client

    def _ensure_es(self) -> Elasticsearch:
        if self.es_client is None:
            self.es_client = get_es_client()
        if not self.es_client.ping():
            raise ConnectionError("Elasticsearch ping failed")
        return self.es_client

    def ensure_consumer_group(self) -> None:
        """Crée le consumer group à l'ID 0 avec MKSTREAM s'il n'existe pas."""
        r = self._ensure_redis()
        try:
            r.xgroup_create(self.stream, self.group, id="0", mkstream=True)
            logger.info(
                "Consumer group '%s' créé sur '%s' (MKSTREAM).",
                self.group,
                self.stream,
            )
        except ResponseError as exc:
            if "BUSYGROUP" in str(exc):
                logger.debug("Consumer group '%s' déjà existant.", self.group)
            else:
                raise

    def send_to_dead_letter(
        self,
        message_id: str,
        fields: dict[str, Any],
        reason: str,
    ) -> None:
        """Envoie un message invalide dans logs:dead-letter puis l'acquitte."""
        r = self._ensure_redis()
        dlq_entry = {
            "original_stream": self.stream,
            "original_id": message_id,
            "error": reason,
            "payload": str(fields.get("payload", "")),
            "failed_at": datetime.now(timezone.utc).isoformat(),
        }
        r.xadd(self.dead_letter_stream, dlq_entry)
        r.xack(self.stream, self.group, message_id)
        logger.warning(
            "Message %s envoyé en dead-letter (%s) et acquitté : %s",
            message_id,
            self.dead_letter_stream,
            reason,
        )

    def _index_batch(self, messages: list[tuple[str, dict[str, Any]]]) -> tuple[int, int, int]:
        """Valide, indexe en bulk dans ES et XACK uniquement les succès confirmés."""
        if not messages:
            return 0, 0, 0

        r = self._ensure_redis()
        es = self._ensure_es()

        valid_entries: list[tuple[str, dict[str, Any]]] = []
        dlq_count = 0

        for msg_id, fields in messages:
            event, error_reason = parse_and_validate_entry(fields)
            if error_reason is not None or event is None:
                self.send_to_dead_letter(msg_id, fields, error_reason or "Erreur inconnue")
                dlq_count += 1
            else:
                valid_entries.append((msg_id, event))

        if not valid_entries:
            return 0, 0, dlq_count

        operations: list[dict[str, Any]] = []
        for _, event in valid_entries:
            index_name = compute_index_name(event["@timestamp"])
            operations.append({"index": {"_index": index_name, "_id": event["event_id"]}})
            operations.append(event)

        response = es.bulk(operations=operations)
        items = response.get("items", [])

        acked_ids: list[str] = []
        failed_count = 0

        for (msg_id, event), item in zip(valid_entries, items):
            action_result = item.get("index") or item.get("create") or next(iter(item.values()), {})
            status = action_result.get("status", 500)
            error_info = action_result.get("error")

            if error_info is None and 200 <= int(status) < 300:
                acked_ids.append(msg_id)
            else:
                failed_count += 1
                logger.error(
                    "Échec d'indexation ES pour msg_id=%s event_id=%s status=%s error=%s",
                    msg_id,
                    event.get("event_id"),
                    status,
                    error_info,
                )

        if len(items) != len(valid_entries):
            logger.error(
                "Nombre d'éléments bulk (%d) différent du batch (%d).",
                len(items),
                len(valid_entries),
            )

        if acked_ids:
            r.xack(self.stream, self.group, *acked_ids)

        return len(acked_ids), failed_count, dlq_count

    def reclaim_pending(self, min_idle_ms: int | None = None) -> tuple[int, int, int]:
        """Reprend les messages en attente (PEL) via XAUTOCLAIM et les traite."""
        r = self._ensure_redis()
        idle_ms = self.claim_idle_ms if min_idle_ms is None else min_idle_ms
        start_id = "0-0"
        total_acked = 0
        total_failed = 0
        total_dlq = 0

        while True:
            result = r.xautoclaim(
                self.stream,
                self.group,
                self.consumer_name,
                min_idle_time=idle_ms,
                start_id=start_id,
                count=self.batch_size,
            )
            next_id = result[0]
            claimed_messages = result[1]

            if not claimed_messages:
                break

            logger.info(
                "XAUTOCLAIM : %d message(s) en attente repris (idle >= %d ms).",
                len(claimed_messages),
                idle_ms,
            )
            acked, failed, dlq = self._index_batch(claimed_messages)
            total_acked += acked
            total_failed += failed
            total_dlq += dlq

            if next_id in ("0-0", b"0-0") or len(claimed_messages) < self.batch_size:
                break
            start_id = next_id

        self._last_claim_ts = time.monotonic()
        return total_acked, total_failed, total_dlq

    def process_once(self, block_ms: int | None = None) -> tuple[int, int, int]:
        """Lit un lot de nouveaux messages via XREADGROUP et les indexe."""
        r = self._ensure_redis()
        effective_block = self.block_ms if block_ms is None else block_ms
        entries = r.xreadgroup(
            groupname=self.group,
            consumername=self.consumer_name,
            streams={self.stream: ">"},
            count=self.batch_size,
            block=effective_block,
        )
        if not entries:
            return 0, 0, 0

        _, messages = entries[0]
        return self._index_batch(messages)

    def run(self, max_idle_cycles: int | None = None) -> None:
        """Boucle principale avec reprise au démarrage, XAUTOCLAIM périodique et backoff."""
        backoff = self.backoff_initial_s
        initialized = False
        idle_cycles = 0

        while self._running:
            try:
                if not initialized:
                    self.ensure_consumer_group()
                    self._ensure_es()
                    # Au démarrage, reprendre immédiatement les messages en attente
                    self.reclaim_pending(min_idle_ms=0)
                    initialized = True
                    backoff = self.backoff_initial_s

                now = time.monotonic()
                if now - self._last_claim_ts >= self.claim_interval_s:
                    self.reclaim_pending(min_idle_ms=self.claim_idle_ms)

                acked, failed, dlq = self.process_once()
                backoff = self.backoff_initial_s

                if acked or failed or dlq:
                    idle_cycles = 0
                    logger.info(
                        "Lot traité : acked=%d, failed=%d, dlq=%d",
                        acked,
                        failed,
                        dlq,
                    )
                else:
                    idle_cycles += 1
                    if max_idle_cycles is not None and idle_cycles >= max_idle_cycles:
                        logger.info("Arrêt après %d cycles vides.", idle_cycles)
                        break

            except (RedisError, ESTransportError, ConnectionError, OSError) as exc:
                logger.warning(
                    "Connexion perdue (%s). Nouvelle tentative dans %.1fs...",
                    exc,
                    backoff,
                )
                initialized = False
                # Réinitialiser les clients si non injectés pour forcer une reconnexion propre
                self.redis_client = None
                self.es_client = None
                time.sleep(backoff)
                backoff = min(backoff * 2.0, self.backoff_max_s)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Consumer Redis Streams -> Elasticsearch"
    )
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--block-ms", type=int, default=2000)
    parser.add_argument("--claim-idle-ms", type=int, default=10000)
    parser.add_argument(
        "--drain",
        action="store_true",
        help="Traiter les messages disponibles puis quitter après 2 cycles vides",
    )
    args = parser.parse_args()

    consumer = RedisToElasticsearchConsumer(
        batch_size=args.batch_size,
        block_ms=args.block_ms,
        claim_idle_ms=args.claim_idle_ms,
    )

    def _handle_signal(signum, _frame):
        logger.info("Signal %s reçu, arrêt en cours...", signum)
        consumer.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    consumer.run(max_idle_cycles=2 if args.drain else None)


if __name__ == "__main__":
    main()
