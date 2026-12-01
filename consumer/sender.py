"""
Alert sender and submitter.

Reads the fraud-alerts topic and POSTs each alert to the grader as soon as it arrives.
When it reads the DONE message (written by the detector after EOS), it knows every alert before it
has been sent, because a single-partition topic keeps messages in order. Then it POSTs /submit.

HTTP code (one session, retries) adapted from the README's "Submission" section.
"""

import json
import os
import time
import traceback
from collections import Counter

import httpx
from quixstreams import Application

from common import ALERTS_TOPIC, log, topic_config

KAFKA_BROKER = os.environ["KAFKA_BROKER"]
GRADER_URL = os.environ["GRADER_URL"]
STUDENT_ID = os.environ["STUDENT_ID"]

# Running totals, read by the metrics reporter in main.py
stats = {"alerts_sent": 0, "alerts_failed": 0, "sent_by_pattern": Counter()}

# One HTTP session for the whole run: reusing a connection takes milliseconds, a new one 1-3 seconds
session = httpx.Client()
session.headers["Authorization"] = f"Bearer {os.environ['WS_TOKEN']}"  # never printed or logged


def post(path, body, tries=5):
    """POST JSON to /alert or /submit, retrying on connection errors, timeouts and 5xx."""
    for i in range(tries):
        try:
            resp = session.post(GRADER_URL + path, json=body, timeout=10)
            if resp.status_code < 500:
                return resp  # 200, or a 4xx to read and log
        except httpx.HTTPError as e:
            log(f"{path} failed: {e}", who="sender")
        time.sleep(0.5 * (i + 1))
    raise RuntimeError(f"{path} failed after {tries} tries")


def send_alert(alert):
    """Send one alert. A failure is logged, not raised, so one bad alert can't stop the rest."""
    try:
        resp = post("/alert", alert)
    except RuntimeError as e:
        stats["alerts_failed"] += 1
        log(str(e), who="sender")
        return
    if resp.status_code == 200:
        stats["alerts_sent"] += 1
        stats["sent_by_pattern"][alert["pattern"]] += 1
    else:
        stats["alerts_failed"] += 1
        log(f"/alert returned {resp.status_code}: {resp.text}", who="sender")


def submit(done):
    """Send the final /submit. On practice rounds the reply includes the score, so it goes in the log."""
    body = {
        "student_id": STUDENT_ID,
        "round_id": done["round_id"],
        "events_received": done["events_received"],
    }
    resp = post("/submit", body)
    log(f"/submit returned {resp.status_code}: {resp.text}", who="sender")


def run_sender():
    """Read fraud-alerts from the start; send each alert; submit when DONE arrives."""
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="alert-sender",  # its own group, so it reads fraud-alerts independently
        auto_offset_reset="earliest",
    )
    app.topic(ALERTS_TOPIC, config=topic_config())  # create the topic if the detector hasn't yet

    with app.get_consumer() as consumer:
        consumer.subscribe([ALERTS_TOPIC])
        log("waiting for alerts", who="sender")
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error() is not None:
                log(f"Kafka error: {msg.error()}", who="sender")
                continue

            alert = json.loads(msg.value())
            if alert.get("type") == "DONE":
                log(f"DONE received after {stats['alerts_sent']} alerts sent, submitting", who="sender")
                submit(alert)
                consumer.store_offsets(message=msg)
                return

            send_alert(alert)
            consumer.store_offsets(message=msg)


def run_sender_safely():
    """Thread entry point. If the sender crashes, stop the whole consumer so the failure is visible."""
    try:
        run_sender()
    except Exception:
        log(traceback.format_exc(), who="sender")
        log("FATAL: alert sender crashed, exiting", who="sender")
        os._exit(1)  # same fail-fast choice as producer/main.py
