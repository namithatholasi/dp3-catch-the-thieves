"""
Cardholder notes (optional part of pattern 1).

Some cards have a second user in another city, and the only evidence is an earlier note such as
"my husband will be using our card in Phoenix from today through Friday". An LLM (NVIDIA's free API,
which works like OpenAI's) pulls the city, its approximate lat/lon and the dates out of each note.

- Notes are read on a background thread, so swipes never wait for the LLM (a call takes seconds).
- Results are stored in Redis: notes:<card_id> (a list of JSON results).
- While a card's note is still being read (note_pending:<card_id>), pattern 1 alerts for that card are
  held in held_travel:<card_id> and decided once the note is done (or at EOS).
- An impossible-travel pair is explained if either swipe is within 100 km of the note's city
  and on a date the note covers (the README's matching rule).

API call written from the README's "Cardholder notes and the LLM" section (no course example covers LLMs).
If NVIDIA_API_KEY isn't set, notes are skipped and pattern 1 alerts are sent as normal.
"""

import json
import os
import queue
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone

import httpx

from common import haversine_km, log

NVIDIA_API_KEY = os.environ.get("NVIDIA_API_KEY", "")  # never printed or logged
LLM_MODEL = os.environ.get("LLM_MODEL", "nvidia/nemotron-3.5-lightning-30b-a3b")
# Nemotron models "think" before answering unless told not to; thinking took 13+ s per note, without it < 1 s
LLM_DISABLE_THINKING = os.environ.get("LLM_DISABLE_THINKING", "true") == "true"
# Only for models that "think" before answering (e.g. "low"); leave empty for models that don't
LLM_REASONING_EFFORT = os.environ.get("LLM_REASONING_EFFORT", "")
LLM_URL = "https://integrate.api.nvidia.com/v1/chat/completions"

MATCH_KM = 100           # a swipe within 100 km of the note's city counts as that city
NOTE_TTL = 60 * 60       # real seconds: longer than a round
MIN_GAP_SECS = 1.6       # at most ~37 calls a minute, under the free limit of 40
EOS_WAIT_SECS = 15       # at EOS, wait at most this long for notes still being read
NOTE_WORKERS = 2         # read 2 notes at a time, so one slow answer can't build a backlog

inbox = queue.Queue()    # notes waiting to be read by the background threads
lock = threading.Lock()  # so "is a note pending?" and "note finished" can't interleave
rate_lock = threading.Lock()  # shared by the workers, so together they stay under the rate limit
next_call = {"at": 0.0}       # earliest time (time.time()) the next LLM call may start
stats = {"notes_read": 0, "notes_travel": 0, "notes_failed": 0, "alerts_held": 0}
send_alerts = None       # set by start(): writes a list of alerts to fraud-alerts

session = httpx.Client()
session.headers["Authorization"] = f"Bearer {NVIDIA_API_KEY}"


def enabled():
    return bool(NVIDIA_API_KEY)


def date_of(ms):
    """Milliseconds since 1970 -> 'YYYY-MM-DD' (UTC), to compare with a note's dates."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


# ---------- Reading a note with the LLM ----------

PROMPT = """You read notes that credit card holders send to their bank.
The note was posted on {posted}. Note: "{text}"

Calendar starting on the posting day:
{calendar}

Does the note say the card will be used in another city during certain dates?
Reply with ONLY a JSON object, no other text:
{{"is_travel": true or false, "city": "city name or null", "lat": latitude or null, "lon": longitude or null,
  "start": "YYYY-MM-DD or null", "end": "YYYY-MM-DD or null"}}
Give the city's approximate latitude and longitude. For relative dates like "today" or "through Friday",
look the date up in the calendar above (the first matching day). If a date has no year, use the posting year."""

CALENDAR_DAYS = 21  # three weeks covers "through next Sunday" and similar


def calendar_from(event_time):
    """'Wed 2039-03-16', 'Thu 2039-03-17', ... so the model looks dates up instead of counting days
    (a small model got "through Friday" wrong when it had to count)."""
    first = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    days = [first + timedelta(days=i) for i in range(CALENDAR_DAYS)]
    return ", ".join(day.strftime("%a %Y-%m-%d") for day in days)


def parse_reply(text):
    """Pull the JSON object out of the model's reply and check it. Raises ValueError if it's malformed."""
    if not text:
        raise ValueError("empty reply (the model may have run out of tokens while thinking)")
    start, end = text.find("{"), text.rfind("}")
    if start == -1 or end == -1:
        raise ValueError("no JSON in reply")
    data = json.loads(text[start:end + 1])
    if not data.get("is_travel"):
        return {"is_travel": False}
    for day in (data["start"], data["end"]):
        datetime.strptime(day, "%Y-%m-%d")  # raises ValueError if it isn't a real date
    return {
        "is_travel": True,
        "city": str(data["city"]),
        "lat": float(data["lat"]),
        "lon": float(data["lon"]),
        "start": data["start"],
        "end": data["end"],
    }


def wait_for_rate_limit():
    """Space LLM calls MIN_GAP_SECS apart across all workers (the limit is per key, not per thread)."""
    with rate_lock:
        now = time.time()
        if next_call["at"] > now:
            time.sleep(next_call["at"] - now)
        next_call["at"] = max(now, next_call["at"]) + MIN_GAP_SECS


def read_note(note, tries=2):
    """Ask the LLM about one note. Returns the parsed result, or None if every try failed."""
    body = {
        "model": LLM_MODEL,
        "temperature": 0,  # same note -> same answer
        "max_tokens": 1000,  # plenty for the JSON answer (and any "thinking", if it's left on)
        "messages": [{"role": "user", "content": PROMPT.format(
            posted=datetime.fromisoformat(note["event_time"].replace("Z", "+00:00")).strftime("%A %Y-%m-%d"),
            text=note["text"],
            calendar=calendar_from(note["event_time"]),
        )}],
    }
    if LLM_DISABLE_THINKING:
        body["chat_template_kwargs"] = {"enable_thinking": False}
    if LLM_REASONING_EFFORT:
        body["reasoning_effort"] = LLM_REASONING_EFFORT  # most models reject this setting, so only when set
    for i in range(tries):
        wait_for_rate_limit()
        try:
            started = time.time()
            resp = session.post(LLM_URL, json=body, timeout=30)
            resp.raise_for_status()
            result = parse_reply(resp.json()["choices"][0]["message"]["content"])
            result["secs"] = round(time.time() - started, 1)  # how long the call took, for the log
            return result
        except httpx.HTTPStatusError as e:
            # The API's error body says why (e.g. a bad setting); it never contains the key
            log(f"note {note['note_id']} try {i + 1} failed: HTTP {e.response.status_code} "
                f"{e.response.text[:200]}", who="notes")
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as e:
            log(f"note {note['note_id']} try {i + 1} failed: {type(e).__name__}: {e}", who="notes")
    return None


# ---------- Deciding pattern 1 alerts ----------

def explained(card, earlier, later, r):
    """True if a note on this card names the city of either swipe, on that swipe's date.
    earlier/later are (txn_id, lat, lon, ms)."""
    for raw in r.lrange(f"notes:{card}", 0, -1):
        note = json.loads(raw)
        if note.get("unreadable"):
            return True  # safety net: the LLM couldn't read this card's note, and a note almost always
                         # means a shared card (unread notes caused ~86 false alarms in a practice round)
        for _, lat, lon, ms in (earlier, later):
            near = haversine_km(lat, lon, note["lat"], note["lon"]) <= MATCH_KM
            if near and note["start"] <= date_of(ms) <= note["end"]:
                return True
    return False


def check_travel(card, earlier, later, alert, r):
    """Called by pattern 1 for each impossible pair. Returns "explained", "held" or "alert"."""
    with lock:
        if explained(card, earlier, later, r):
            return "explained"
        if enabled() and int(r.get(f"note_pending:{card}") or 0) > 0:
            held = {"alert": alert, "earlier": earlier, "later": later}
            r.rpush(f"held_travel:{card}", json.dumps(held))
            r.expire(f"held_travel:{card}", NOTE_TTL)
            stats["alerts_held"] += 1
            return "held"
    return "alert"


def release_held(card, r):
    """Decide every alert held for this card now that its notes are read. Returns the real alerts."""
    key = f"held_travel:{card}"
    alerts = []
    for raw in r.lrange(key, 0, -1):
        held = json.loads(raw)
        if not explained(card, held["earlier"], held["later"], r):
            alerts.append(held["alert"])
    r.delete(key)
    return alerts


def release_all_held(r):
    """EOS: give notes still being read a few seconds, then decide every held alert."""
    deadline = time.time() + EOS_WAIT_SECS
    while inbox.unfinished_tasks and time.time() < deadline:
        time.sleep(0.2)
    alerts = []
    with lock:
        for key in r.scan_iter("held_travel:*"):
            alerts += release_held(key.split(":", 1)[1], r)
    return alerts


# ---------- Background thread ----------

def handle_note(note, r):
    """Called by main.py for each cardholder_note: mark the card as pending and queue the note."""
    if not enabled():
        return
    with lock:
        r.incr(f"note_pending:{note['card_id']}")  # a counter, in case a card gets more than one note
        r.expire(f"note_pending:{note['card_id']}", NOTE_TTL)
    inbox.put(note)


def finish_note(note, result, r):
    """Store the note's result; if no more notes are pending for the card, release its held alerts."""
    card = note["card_id"]
    with lock:
        if result is None:
            result = {"unreadable": True}  # see the safety net in explained()
        if result.get("unreadable") or result["is_travel"]:
            r.rpush(f"notes:{card}", json.dumps(result))
            r.expire(f"notes:{card}", NOTE_TTL)
        if r.decr(f"note_pending:{card}") > 0:
            return
        r.delete(f"note_pending:{card}")
        alerts = release_held(card, r)
    if alerts:
        send_alerts(alerts)


def worker(r):
    """Read queued notes, forever (NOTE_WORKERS of these run side by side)."""
    while True:
        note = inbox.get()
        result = None
        try:
            result = read_note(note)
            if result is None:
                stats["notes_failed"] += 1
            else:
                stats["notes_read"] += 1
                if result["is_travel"]:
                    stats["notes_travel"] += 1
                    log(f"note {note['note_id']} card {note['card_id']}: {result['city']} "
                        f"{result['start']} to {result['end']} ({result['secs']}s)", who="notes")
        except Exception:
            stats["notes_failed"] += 1
            log(traceback.format_exc(), who="notes")
        finally:
            finish_note(note, result, r)  # always, so a failed note can't hold alerts forever
            inbox.task_done()


def start(r, write_alerts):
    """Start the note reader thread. write_alerts(list) sends released alerts to fraud-alerts."""
    global send_alerts
    send_alerts = write_alerts
    if not enabled():
        log("NVIDIA_API_KEY not set: notes are skipped, pattern 1 alerts are sent as normal", who="notes")
        return
    log(f"reading notes with {LLM_MODEL}, {NOTE_WORKERS} at a time", who="notes")
    for _ in range(NOTE_WORKERS):
        threading.Thread(target=worker, args=(r,), daemon=True).start()
