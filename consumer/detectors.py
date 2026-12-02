"""
Fraud detectors for patterns 1-4.

Each check takes one swipe (a dict) and the Redis client, and returns a list of alerts.
An alert is a dict like {"pattern": "card_testing", "card_id": ..., "txn_ids": [...], "event_time": ...}.
main.py adds the round_id and writes each alert to the fraud-alerts topic.

All times are event_time (the simulated clock in each message), never the computer's clock.
"""

from datetime import datetime, timezone

# ---------- Time helpers ----------

def to_ms(event_time):
    """'2030-01-08T09:14:01.077Z' -> milliseconds since 1970 (a number we can subtract and sort)."""
    return round(datetime.fromisoformat(event_time.replace("Z", "+00:00")).timestamp() * 1000)


def to_iso(ms):
    """Milliseconds since 1970 -> '2030-01-08T09:14:01.077Z' (the format the grader expects)."""
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(ms) % 1000:03d}Z"


# ---------- Pattern 2: card testing ----------
# 5 or more swipes under $2.00 on one card within any 10 minutes of event time.
#
# Redis: one sorted set per card, tiny:<card_id>. Each member is a txn_id and its score is the
# swipe's event_time in ms, so Redis keeps the set in time order even when swipes arrive late.
# Pattern 3 will reuse this same tiny-swipe history.

TINY_AMOUNT = 2.00               # "tiny" means amount < $2.00
TESTING_WINDOW_MS = 10 * 60 * 1000  # 10 minutes of event time
TESTING_COUNT = 5                # 5 or more tiny swipes in the window
TINY_TTL = 10 * 60               # real seconds: expire a card's tiny history 10 min after its last tiny swipe.
                                 # 10 real minutes is several simulated hours, enough for late swipes,
                                 # and a whole round only lasts ~19 minutes.


def find_burst(swipes):
    """Given [(txn_id, ms), ...] in time order, return the first 5 in a row that fit in 10 minutes, or None."""
    for i in range(len(swipes) - TESTING_COUNT + 1):
        first_ms = swipes[i][1]
        fifth_ms = swipes[i + TESTING_COUNT - 1][1]
        if fifth_ms - first_ms <= TESTING_WINDOW_MS:
            return swipes[i:i + TESTING_COUNT]
    return None


def check_card_testing(swipe, r):
    """Store a tiny swipe and alert if its card now has a burst of 5 within 10 minutes."""
    if swipe["amount"] >= TINY_AMOUNT:
        return []

    card = swipe["card_id"]
    ms = to_ms(swipe["event_time"])
    tiny_key = f"tiny:{card}"
    alerted_key = f"alerted:card_testing:{card}"  # event time (ms) of the last burst we alerted on

    # One round trip to Redis for all four commands (a pipeline), instead of four separate calls
    pipe = r.pipeline()
    pipe.zadd(tiny_key, {swipe["txn_id"]: ms})
    pipe.expire(tiny_key, TINY_TTL)
    # Only tiny swipes within 10 minutes either side of this one can form a burst with it
    pipe.zrangebyscore(tiny_key, ms - TESTING_WINDOW_MS, ms + TESTING_WINDOW_MS, withscores=True)
    pipe.get(alerted_key)
    _, _, nearby, last_alert_ms = pipe.execute()

    burst = find_burst(nearby)
    if burst is None:
        return []

    fifth_ms = burst[-1][1]
    # One alert per incident: a burst within 10 minutes of the one we already alerted on is the same attack
    if last_alert_ms is not None and abs(fifth_ms - float(last_alert_ms)) <= TESTING_WINDOW_MS:
        return []

    r.set(alerted_key, fifth_ms, ex=TINY_TTL)
    return [{
        "pattern": "card_testing",
        "card_id": card,
        "txn_ids": [txn_id for txn_id, _ in burst],
        "event_time": to_iso(fifth_ms),  # the 5th tiny swipe of the burst
    }]


# ---------- Run every detector ----------

def check_swipe(swipe, r):
    """Run every detector on one new (non-duplicate) swipe. Returns a list of alerts."""
    alerts = []
    alerts += check_card_testing(swipe, r)
    return alerts


def check_at_eos(r):
    """At EOS every late swipe has arrived: check anything still waiting. Returns a list of alerts.
    Pattern 2 has nothing waiting: every tiny swipe is checked the moment it arrives, late ones included."""
    alerts = []
    return alerts
