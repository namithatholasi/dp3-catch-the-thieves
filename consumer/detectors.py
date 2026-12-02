"""
Fraud detectors for patterns 1-4.

Each check takes one swipe (a dict) and the Redis client, and returns a list of alerts.
An alert is a dict like {"pattern": "card_testing", "card_id": ..., "txn_ids": [...], "event_time": ...}.
main.py adds the round_id and writes each alert to the fraud-alerts topic.

All times are event_time (the simulated clock in each message), never the computer's clock.
"""

import json
import math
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


# ---------- Pattern 1: impossible travel ----------
# Two consecutive in-person swipes on one card (by event time) that would need a speed over 900 km/h.
#
# Redis: one sorted set per card, inperson:<card_id>. Member "txn_id|lat|lon", score = event_time in ms.
# A late swipe lands in its correct place, so we compare it with the swipe just BEFORE it and just AFTER it.

EARTH_RADIUS_KM = 6371         # the README's value (Redis GEODIST uses 6372.8, which is why we don't use it)
MAX_SPEED_KMH = 900
TRAVEL_COOLDOWN_MS = 60 * 60 * 1000  # one alert per incident: skip new alerts on a card within 1 simulated hour
INPERSON_TTL = 10 * 60         # real seconds, same reasoning as TINY_TTL


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance between two points on Earth, in km."""
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def is_impossible(earlier, later):
    """earlier/later are (txn_id, lat, lon, ms). True if going from one to the other needs > 900 km/h."""
    km = haversine_km(earlier[1], earlier[2], later[1], later[2])
    hours = (later[3] - earlier[3]) / (1000 * 60 * 60)
    if hours == 0:
        return km > 0  # same moment, two different places
    return km / hours > MAX_SPEED_KMH


def parse_member(member, ms):
    """'txn_id|lat|lon' and its score -> (txn_id, lat, lon, ms)."""
    txn_id, lat, lon = member.split("|")
    return (txn_id, float(lat), float(lon), ms)


def neighbor(candidates, own_member):
    """First swipe in the list that isn't the new swipe itself, or None."""
    for member, ms in candidates:
        if member != own_member:
            return parse_member(member, ms)
    return None


def check_impossible_travel(swipe, r):
    """Store an in-person swipe and alert if it, or the swipe right after it, breaks the speed limit."""
    if swipe["channel"] != "in_person":
        return []  # online lat/lon is the merchant's home address, not where the card was

    card = swipe["card_id"]
    ms = to_ms(swipe["event_time"])
    member = f"{swipe['txn_id']}|{swipe['lat']}|{swipe['lon']}"
    key = f"inperson:{card}"
    alerted_key = f"alerted:impossible_travel:{card}"

    # One round trip: store this swipe, then fetch the swipes just before and just after it in time
    pipe = r.pipeline()
    pipe.zadd(key, {member: ms})
    pipe.expire(key, INPERSON_TTL)
    pipe.zrevrangebyscore(key, ms, "-inf", start=0, num=2, withscores=True)  # this swipe + the one before
    pipe.zrangebyscore(key, ms, "+inf", start=0, num=2, withscores=True)     # this swipe + the one after
    pipe.get(alerted_key)
    _, _, before, after, last_alert_ms = pipe.execute()

    this = parse_member(member, ms)
    prev = neighbor(before, member)
    nxt = neighbor(after, member)

    # Each impossible pair is reported on its LATER swipe, as the README asks
    later_swipes = []
    if prev and is_impossible(prev, this):
        later_swipes.append(this)
    if nxt and is_impossible(this, nxt):
        later_swipes.append(nxt)  # a late swipe can make the swipe after it impossible

    alerts = []
    for later in later_swipes:
        if last_alert_ms is not None and abs(later[3] - float(last_alert_ms)) <= TRAVEL_COOLDOWN_MS:
            continue  # same incident as an alert we already sent
        last_alert_ms = later[3]
        r.set(alerted_key, later[3], ex=INPERSON_TTL)
        alerts.append({
            "pattern": "impossible_travel",
            "card_id": card,
            "txn_ids": [later[0]],
            "event_time": to_iso(later[3]),
        })
    return alerts


# ---------- Pattern 3: test then cash-out ----------
# 1 or 2 tiny swipes (< $2.00), then a $500+ electronics or gift_card purchase within 15 minutes.
#
# The big purchase can arrive before its tiny swipes (they can be late), so we don't decide right away.
# Each big purchase goes on a waiting list: Redis sorted set pending:cashout, member "card|txn_id|ms",
# score = the event time at which to decide (purchase time + grace period).
# The tiny-swipe history comes from pattern 2 (tiny:<card_id>), so it isn't built twice.

CASHOUT_AMOUNT = 500.00
CASHOUT_CATEGORIES = ("electronics", "gift_card")
PROBE_WINDOW_MS = 15 * 60 * 1000    # tiny swipes must be within 15 minutes before the big purchase
CASHOUT_GRACE_MS = 30 * 60 * 1000   # wait 30 simulated minutes for late tiny swipes before deciding
CHECK_EVERY_MS = 60 * 1000          # check the waiting list each time the stream moves 1 more simulated minute
PENDING_KEY = "pending:cashout"
PENDING_TTL = 60 * 60               # real seconds: longer than a round

# How far the stream has gotten: the newest event_time seen so far (ms)
clock = {"newest_ms": 0, "last_check_ms": 0}


def hold_cashout(swipe, r):
    """Put a big electronics/gift-card purchase on the waiting list instead of deciding now."""
    if swipe["amount"] < CASHOUT_AMOUNT or swipe["category"] not in CASHOUT_CATEGORIES:
        return
    ms = to_ms(swipe["event_time"])
    member = f"{swipe['card_id']}|{swipe['txn_id']}|{ms}"
    pipe = r.pipeline()
    pipe.zadd(PENDING_KEY, {member: ms + CASHOUT_GRACE_MS})
    pipe.expire(PENDING_KEY, PENDING_TTL)
    pipe.execute()


def decide_cashout(member, r):
    """Count the card's tiny swipes in the 15 minutes before the purchase: 1 or 2 means fraud."""
    card, txn_id, ms = member.split("|")
    ms = int(ms)
    # "(" makes the upper bound exclusive: the tiny swipes must come BEFORE the purchase
    probes = r.zcount(f"tiny:{card}", ms - PROBE_WINDOW_MS, f"({ms}")
    if probes in (1, 2):  # 0 = a normal big purchase; 3+ isn't this pattern (5+ is card testing)
        return [{
            "pattern": "test_then_cashout",
            "card_id": card,
            "txn_ids": [txn_id],
            "event_time": to_iso(ms),  # the big purchase
        }]
    return []


def decide_due_cashouts(r, up_to_ms):
    """Decide every waiting purchase whose grace period has passed, and remove it from the list."""
    due = r.zrangebyscore(PENDING_KEY, "-inf", up_to_ms)
    alerts = []
    for member in due:
        alerts += decide_cashout(member, r)
    if due:
        r.zrem(PENDING_KEY, *due)
    return alerts


def check_waiting_list(swipe, r):
    """Move the stream clock forward; once per simulated minute, decide purchases that are due."""
    clock["newest_ms"] = max(clock["newest_ms"], to_ms(swipe["event_time"]))
    if clock["newest_ms"] - clock["last_check_ms"] < CHECK_EVERY_MS:
        return []
    clock["last_check_ms"] = clock["newest_ms"]
    return decide_due_cashouts(r, clock["newest_ms"])


# ---------- Pattern 4: merchant burst ----------
# A merchant suddenly sees many DIFFERENT cards in a few minutes, far more than its own normal rate.
#
# Redis: one sorted set per merchant, merchant:<merchant_id>. Member = card_id, score = the latest
# event time that card was seen there. A set can't hold a card twice, so counting members counts
# distinct cards. No second topic is needed: with 1 partition, this consumer sees every merchant's swipes.

BURST_WINDOW_MS = 5 * 60 * 1000          # short window: 5 simulated minutes
BASELINE_MS = 3 * 60 * 60 * 1000         # normal rate: the 3 simulated hours before the short window
MIN_BURST_CARDS = 30                     # "dozens of cards"
BURST_MULTIPLIER = 5                     # "many times" the merchant's normal rate
VENUE_BUFFER_MS = 60 * 60 * 1000         # skip venue swipes from 1 hour before to 1 hour after an event
BURST_COOLDOWN_MS = 60 * 60 * 1000       # one alert per incident: skip a merchant for 1 simulated hour
MERCHANT_TTL = 10 * 60                   # real seconds, same reasoning as TINY_TTL


def is_venue_crowd(swipe, ms, r):
    """True for a venue swipe within an hour of one of that venue's scheduled events (from BOS)."""
    if swipe["category"] != "venue":
        return False
    starts = r.hget("venue_events", swipe["merchant_id"])
    if starts is None:
        return False
    return any(abs(ms - to_ms(start)) <= VENUE_BUFFER_MS for start in json.loads(starts))


def check_merchant_burst(swipe, r):
    """Record this card at this merchant and alert if the merchant's distinct cards just spiked."""
    ms = to_ms(swipe["event_time"])
    if is_venue_crowd(swipe, ms, r):
        return []  # a crowd before a show, not fraud (and kept out of the venue's normal rate)

    merchant = swipe["merchant_id"]
    key = f"merchant:{merchant}"
    alerted_key = f"alerted:merchant_burst:{merchant}"
    window_start = ms - BURST_WINDOW_MS
    baseline_start = window_start - BASELINE_MS

    pipe = r.pipeline()
    pipe.zadd(key, {swipe["card_id"]: ms}, gt=True)  # gt: a late (older) swipe never overwrites a newer time
    pipe.zremrangebyscore(key, "-inf", f"({baseline_start}")  # drop cards older than we'll ever compare
    pipe.expire(key, MERCHANT_TTL)
    pipe.zcount(key, window_start, ms)                    # distinct cards in the last 5 minutes
    pipe.zcount(key, baseline_start, f"({window_start}")  # distinct cards in the 3 hours before that
    pipe.get(alerted_key)
    _, _, _, now_cards, baseline_cards, last_alert_ms = pipe.execute()

    # The normal rate, per 5-minute window: 3 hours holds 36 five-minute windows
    normal_per_window = baseline_cards / (BASELINE_MS / BURST_WINDOW_MS)
    if now_cards < MIN_BURST_CARDS or now_cards < BURST_MULTIPLIER * normal_per_window:
        return []
    if last_alert_ms is not None and abs(ms - float(last_alert_ms)) <= BURST_COOLDOWN_MS:
        return []  # same burst we already alerted on

    r.set(alerted_key, ms, ex=MERCHANT_TTL)
    return [{
        "pattern": "merchant_burst",
        "merchant_id": merchant,
        "event_time": to_iso(ms),  # the swipe that pushed the count over the threshold
    }]


# ---------- Run every detector ----------

def check_swipe(swipe, r):
    """Run every detector on one new (non-duplicate) swipe. Returns a list of alerts."""
    alerts = []
    alerts += check_impossible_travel(swipe, r)
    alerts += check_card_testing(swipe, r)  # also stores the tiny-swipe history pattern 3 reads
    alerts += check_merchant_burst(swipe, r)
    hold_cashout(swipe, r)
    alerts += check_waiting_list(swipe, r)
    return alerts


def check_at_eos(r):
    """At EOS every late swipe has arrived, so decide everything still on the waiting list.
    Patterns 1 and 2 have nothing waiting: they check each swipe the moment it arrives."""
    alerts = []
    alerts += decide_due_cashouts(r, "+inf")
    return alerts
