"""Simule un incident (pic d'erreurs ERROR/CRITICAL et 5xx) dans Redis Streams."""

import argparse
import random
import uuid
from datetime import datetime, timezone

from src.producer.redis_client import get_redis_client
from src.producer.redis_producer import publish_event


def generate_incident_event(service: str = "payment-service") -> dict:
    is_access = random.random() < 0.4
    if is_access:
        return {
            "event_id": str(uuid.uuid4()),
            "@timestamp": datetime.now(timezone.utc).isoformat(),
            "service": "api-service",
            "log_type": "access",
            "level": "ERROR",
            "host": "server-01",
            "message": "Internal server error during incident",
            "status_code": random.choice([500, 503]),
            "latency_ms": random.randint(1500, 4500),
            "source_ip": random.choice(["192.168.1.200", "192.168.1.201"]),
        }
    return {
        "event_id": str(uuid.uuid4()),
        "@timestamp": datetime.now(timezone.utc).isoformat(),
        "service": service,
        "log_type": "application",
        "level": random.choice(["ERROR", "CRITICAL"]),
        "host": "server-01",
        "message": random.choice(
            [
                "Database connection failed during checkout",
                "Payment service unavailable - circuit breaker open",
            ]
        ),
        "status_code": None,
        "latency_ms": None,
        "source_ip": random.choice(["192.168.1.10", "192.168.1.25"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulateur d'incident LogMonitoring")
    parser.add_argument("--count", type=int, default=150, help="Nombre d'événements d'incident")
    parser.add_argument("--service", type=str, default="payment-service")
    args = parser.parse_args()

    client = get_redis_client()
    for _ in range(args.count):
        event = generate_incident_event(service=args.service)
        publish_event(client, event)

    print(f"Incident simulé : {args.count} événements ERROR/CRITICAL publiés dans logs:events.")


if __name__ == "__main__":
    main()
