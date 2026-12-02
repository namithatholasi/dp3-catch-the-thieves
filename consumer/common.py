"""
Shared pieces used by every part of the consumer: the log function, the Kafka topic settings,
and the time and distance helpers. Kept in one file so the parts can't disagree about them.
"""

import math
import os
import threading
from datetime import datetime, timezone

from quixstreams.models import TopicConfig

# ---------- Kafka topics ----------

SWIPES_TOPIC = "swipes"        # written by the producer, read by the detector
ALERTS_TOPIC = "fraud-alerts"  # written by the detector, read by the alert sender

# Same settings as producer/main.py. Whichever service starts first creates the topic,
# so both must ask for the same thing.
TOPIC_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour: longer than a 19-minute round, short enough to stay small


def topic_config():
    """1 partition (one consumer reads everything, in order), 1 replica (single broker), 1-hour retention."""
    return TopicConfig(
        num_partitions=1,
        replication_factor=1,
        extra_config={"retention.ms": str(TOPIC_RETENTION_MS)},
    )


# ---------- Time and distance helpers ----------

def to_ms(event_time):
    """'2030-01-08T09:14:01.077Z' -> milliseconds since 1970 (a number we can subtract and sort)."""
    return round(datetime.fromisoformat(event_time.replace("Z", "+00:00")).timestamp() * 1000)


def to_iso(ms):
    """Milliseconds since 1970 -> '2030-01-08T09:14:01.077Z' (the format the grader expects)."""
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(ms) % 1000:03d}Z"


EARTH_RADIUS_KM = 6371  # the README's value (Redis GEODIST uses 6372.8, which is why we don't use it)


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance between two points on Earth, in km."""
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


# ---------- Logging ----------

# One log file per run, e.g. logs/consumer-20261204-142000.log (./logs on your laptop, see docker-compose.yml)
os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/consumer-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
_log_lock = threading.Lock()  # the detector and sender threads both write to the same file


def log(msg, who="consumer"):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [{who}] {msg}"
    with _log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")
