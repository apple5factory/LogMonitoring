
import json
import time
import argparse
import os

from jsonschema import Draft202012Validator, FormatChecker

from src.generator.log_generator import generate_log
from src.producer.redis_client import get_redis_client


# Configuration du Stream Redis
STREAM = "logs:events"

# Chargement du schéma JSON
SCHEMA_PATH = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "../../schemas/event.schema.json")
)

with open(SCHEMA_PATH, encoding="utf-8-sig") as file:
    SCHEMA = json.load(file)

# Création du validateur
validator = Draft202012Validator(
    SCHEMA,
    format_checker=FormatChecker()
)


def publish_event(client, event):
    """Valide un événement puis l'envoie dans Redis Streams."""

    errors = list(validator.iter_errors(event))

    if errors:
        raise ValueError(
            f"Log invalide : {errors[0].message}"
        )

    message_id = client.xadd(
        STREAM,
        {"payload": json.dumps(event)}
    )

    return message_id


def main():
    parser = argparse.ArgumentParser(
        description="Générateur et producteur de logs vers Redis"
    )

    parser.add_argument(
        "--count",
        type=int,
        default=100,
        help="Nombre de logs à générer"
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=0.05,
        help="Intervalle entre deux envois (secondes)"
    )

    args = parser.parse_args()

    if args.count < 1 or args.interval < 0:
        parser.error("--count doit être positif et --interval non négatif")

    client = get_redis_client()

    print("Production des logs en cours...")

    for i in range(args.count):
        event = generate_log()

        message_id = publish_event(client, event)

        print(
            f"{i + 1}/{args.count} - Message envoyé : {message_id}"
        )

        time.sleep(args.interval)

    print("Production terminée.")


if __name__ == "__main__":
    main()
