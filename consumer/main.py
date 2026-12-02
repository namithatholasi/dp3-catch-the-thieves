"""
Consumer: reads the swipes topic, runs the fraud detectors, and writes alerts to the fraud-alerts topic.

Three parts run in this one container:
- detector (main thread): reads swipes, skips duplicates, runs detectors.py, writes alerts to fraud-alerts
- alert sender (background thread, sender.py): reads fraud-alerts and POSTs each alert to the grader
- metrics reporter (background thread): logs running totals every 10 seconds (needed for Canvas Part B)

Alerts pass between the detector and the sender through Kafka, not in memory.
Poll loop and store_offsets adapted from ds3022 06_kafka/bluesky/bluesky-consumer.py.
"""

import json
import os
import threading
import time
import traceback
from collections import Counter

import redis
from quixstreams import Application

import detectors
import notes
import sender
from common import ALERTS_TOPIC, SWIPES_TOPIC, log, topic_config

KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])

# Duplicates always arrive within 5 simulated seconds of the original. Simulated time runs
# ~17x to ~200x faster than real time, so that's well under a second of real time.
# 300 real seconds is far more than enough, and short enough that the keys don't pile up.
DEDUPE_TTL = 300
ROUND_TTL = 60 * 60  # round info (round_id, venue events): 1 hour, longer than a 19-minute round
REPORT_EVERY = 10    # seconds between metrics log lines

# Running totals, read by the metrics reporter
stats = {"swipes": 0, "duplicates": 0, "notes": 0, "alerts_written": 0, "errors": 0,
         "written_by_pattern": Counter()}
round_info = {"round_id": None}  # filled in when BOS arrives


# ---------- Redis ----------

def connect_redis():
    """Connect to Redis, retrying for a few seconds in case it is still starting up."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    for _ in range(30):
        try:
            r.ping()
            return r
        except redis.ConnectionError:
            time.sleep(1)
    raise RuntimeError("could not connect to Redis")


def is_duplicate(swipe, r):
    """True if this txn_id was already seen. SET NX only succeeds the first time, in one Redis call."""
    first_time = r.set(f"seen:{swipe['txn_id']}", 1, nx=True, ex=DEDUPE_TTL)
    return not first_time


# ---------- Round start and end ----------

def start_round(bos, r):
    """BOS: remember the round_id (every alert needs it) and the venue events (pattern 4)."""
    round_info["round_id"] = bos["round_id"]
    r.set("round:id", bos["round_id"], ex=ROUND_TTL)
    # venue merchant_id -> list of event start times (a venue can host more than one event a day)
    starts = {}
    for event in bos.get("venue_events", []):
        starts.setdefault(event["merchant_id"], []).append(event["event_start"])
    for merchant_id, times in starts.items():
        r.hset("venue_events", merchant_id, json.dumps(times))
    r.expire("venue_events", ROUND_TTL)
    log(f"BOS: round {bos['round_id']}, {len(bos.get('venue_events', []))} venue events")


def end_round(eos, r, producer):
    """EOS: check anything still waiting, then write DONE so the sender knows every alert is in."""
    log(f"EOS: total_events={eos.get('total_events')} events_received={eos.get('events_received')}")
    try:
        write_alerts(producer, detectors.check_at_eos(r))
    except Exception:
        # Still write DONE below, so the sender submits on time (a missed /submit costs 5 points)
        stats["errors"] += 1
        log(f"ERROR in the EOS check:\n{traceback.format_exc()}")

    done = {
        "type": "DONE",
        "round_id": round_info["round_id"],
        "events_received": eos.get("events_received"),
        "total_events": eos.get("total_events"),
    }
    producer.produce(topic=ALERTS_TOPIC, key=None, value=json.dumps(done))
    producer.flush(30)  # make sure every alert and DONE are stored in Kafka
    log(f"DONE written after {stats['alerts_written']} alerts: {dict(stats['written_by_pattern'])}")


# ---------- Alerts ----------

def write_alerts(producer, alerts):
    """Add the round_id to each alert and write it to fraud-alerts, keyed by card (or merchant)."""
    for alert in alerts:
        alert["round_id"] = round_info["round_id"]
        key = alert.get("card_id") or alert.get("merchant_id")
        producer.produce(topic=ALERTS_TOPIC, key=key, value=json.dumps(alert))
        log(f"ALERT {alert['pattern']} {key} {alert['event_time']}")
        stats["alerts_written"] += 1
        stats["written_by_pattern"][alert["pattern"]] += 1


# ---------- Detector loop ----------

def handle_message(event, r, producer):
    """Route one message by its type. Returns True when the round is over (EOS)."""
    kind = event["type"]
    if kind == "swipe":
        if is_duplicate(event, r):
            stats["duplicates"] += 1
            return False
        stats["swipes"] += 1
        write_alerts(producer, detectors.check_swipe(event, r))
    elif kind == "cardholder_note":
        stats["notes"] += 1
        notes.handle_note(event, r)
    elif kind == "BOS":
        start_round(event, r)
    elif kind == "EOS":
        end_round(event, r, producer)
        return True
    return False


def safe_handle(msg, r, producer):
    """Handle one Kafka message. If it causes an error, log it and keep going:
    one bad message shouldn't stop the detector for the rest of the round."""
    try:
        event = json.loads(msg.value())
    except ValueError:
        stats["errors"] += 1
        log(f"ERROR: message at offset {msg.offset()} is not JSON, skipped")
        return False
    try:
        return handle_message(event, r, producer)
    except Exception:
        stats["errors"] += 1
        log(f"ERROR handling a {event.get('type')} message (txn {event.get('txn_id')}), skipped:\n"
            f"{traceback.format_exc()}")
        # If EOS itself failed, still report the round as over so the stack can finish
        return event.get("type") == "EOS"


def run_detector(r):
    """Read swipes from the start of the topic until EOS."""
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="fraud-detectors",
        auto_offset_reset="earliest",  # a fresh stack reads the round from its first message
    )
    # Create both topics if they don't exist yet (same settings as the producer)
    app.topic(SWIPES_TOPIC, config=topic_config())
    app.topic(ALERTS_TOPIC, config=topic_config())

    with app.get_consumer() as consumer, app.get_producer() as producer:
        consumer.subscribe([SWIPES_TOPIC])
        # The note reader runs on its own thread; alerts it releases go through the same fraud-alerts topic
        notes.start(r, lambda alerts: write_alerts(producer, alerts))
        log("waiting for swipes")
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error() is not None:
                log(f"Kafka error: {msg.error()}")
                continue

            finished = safe_handle(msg, r, producer)
            # Mark as processed. Offsets are committed to Kafka in batches every few seconds,
            # not once per message, so this doesn't slow the loop down.
            consumer.store_offsets(message=msg)
            if finished:
                return


# ---------- Metrics ----------

def reporter():
    """Log running totals every REPORT_EVERY seconds (Canvas Part B needs these numbers)."""
    while True:
        time.sleep(REPORT_EVERY)
        log(
            f"swipes={stats['swipes']} duplicates={stats['duplicates']} notes={stats['notes']} "
            f"alerts_written={stats['alerts_written']} alerts_sent={sender.stats['alerts_sent']} "
            f"alerts_failed={sender.stats['alerts_failed']} errors={stats['errors']} "
            f"written_by_pattern={dict(stats['written_by_pattern'])} "
            f"notes_read={notes.stats['notes_read']} notes_travel={notes.stats['notes_travel']} "
            f"notes_failed={notes.stats['notes_failed']} alerts_held={notes.stats['alerts_held']}"
        )


def main():
    r = connect_redis()
    threading.Thread(target=reporter, daemon=True).start()
    sender_thread = threading.Thread(target=sender.run_sender_safely, daemon=True)
    sender_thread.start()

    run_detector(r)
    sender_thread.join()  # wait for the sender to send the last alerts and /submit

    log(f"finished: sent {sender.stats['alerts_sent']} alerts, by pattern {dict(sender.stats['sent_by_pattern'])}")


if __name__ == "__main__":
    main()
