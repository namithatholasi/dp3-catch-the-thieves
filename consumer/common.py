"""
Shared pieces used by every part of the consumer: the log function and the Kafka topic settings.
Kept in one file so the detector and the alert sender can't disagree about topic names or settings.
"""

import os
import threading
from datetime import datetime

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
