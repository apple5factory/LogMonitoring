
import random
import uuid
from datetime import datetime, timezone


SERVICES = {
    "access": ["web-service", "api-service"],
    "application": ["auth-service", "payment-service"],
    "system": ["server-monitor", "database-server"]
}

# Les événements HTTP sont associés à leur niveau de gravité.
ACCESS_EVENTS = {
    200: ("INFO", "HTTP request successful"),
    201: ("INFO", "Resource created successfully"),
    400: ("WARNING", "Bad request received"),
    404: ("WARNING", "Requested page not found"),
    500: ("ERROR", "Internal server error"),
    503: ("ERROR", "Service temporarily unavailable")
}

APPLICATION_EVENTS = [
    ("INFO", "User authenticated successfully"),
    ("INFO", "Payment processed successfully"),
    ("WARNING", "Repeated failed login attempts"),
    ("ERROR", "Database connection failed"),
    ("CRITICAL", "Payment service unavailable")
]

SYSTEM_EVENTS = [
    ("INFO", "CPU usage normal"),
    ("WARNING", "Memory usage above threshold"),
    ("ERROR", "Disk space running low"),
    ("CRITICAL", "System resource exhaustion detected"),
    ("INFO", "Server restarted successfully")
]

# Certaines IP sont volontairement répétées pour simuler
# des comportements suspects dans les données de test.
NORMAL_IPS = [
    "192.168.1.10",
    "192.168.1.25",
    "192.168.1.40",
    "192.168.1.55",
    "192.168.1.80"
]

SUSPICIOUS_IPS = [
    "192.168.1.200",
    "192.168.1.201"
]


def generate_log():
    log_type = random.choice(["access", "application", "system"])

    status_code = None
    latency_ms = None

    # On génère plus souvent des IP normales,
    # mais les IP suspectes reviennent régulièrement.
    source_ip = random.choices(
        NORMAL_IPS + SUSPICIOUS_IPS,
        weights=[20, 20, 20, 20, 20, 3, 3],
        k=1
    )[0]

    if log_type == "access":
        status_code = random.choice(list(ACCESS_EVENTS.keys()))

        level, message = ACCESS_EVENTS[status_code]

        latency_ms = random.randint(10, 3000)

        # Simuler des requêtes répétées provenant d'IP suspectes.
        if source_ip in SUSPICIOUS_IPS:
            status_code = random.choice([400, 401, 403, 404])
            level = "WARNING"
            message = "Repeated suspicious HTTP requests"

    elif log_type == "application":
        level, message = random.choice(APPLICATION_EVENTS)

    else:
        level, message = random.choice(SYSTEM_EVENTS)

    return {
        "event_id": str(uuid.uuid4()),
        "@timestamp": datetime.now(timezone.utc).isoformat(),
        "service": random.choice(SERVICES[log_type]),
        "log_type": log_type,
        "level": level,
        "host": "server-01",
        "message": message,
        "status_code": status_code,
        "latency_ms": latency_ms,
        "source_ip": source_ip
    }


if __name__ == "__main__":
    for _ in range(5):
        print(generate_log())
