# DP3: Catch the Thieves

A streaming pipeline that watches a live feed of credit card swipes and reports four kinds of fraud to a grader while the stream is running. Built for DS 3022 by Namitha Tholasi (cku5zp).

The assignment instructions are in the course template: [uvasds-systems/dp3-catch-the-thieves](https://github.com/uvasds-systems/dp3-catch-the-thieves).

## How it works

```mermaid
flowchart LR
    A[WebSocket stream] --> B[Producer]
    B --> C[(Kafka: swipes)]
    C --> D[Detector]
    D <--> R[(Redis)]
    D --> E[(Kafka: fraud-alerts)]
    E --> F[Alert sender]
    F --> G[Grader]
    D -. notes .-> L[Note reader thread] -. LLM .-> N[NVIDIA API]
```

1. **Producer** (`producer/`) reads every message from the WebSocket and writes it to the `swipes` topic, keyed by `card_id`.
2. **Detector** (`consumer/main.py`, `consumer/detectors.py`) reads `swipes`, skips duplicate `txn_id`s, runs the four detectors, and writes each alert to the `fraud-alerts` topic. All state lives in Redis with expiry times.
3. **Note reader** (`consumer/notes.py`) reads cardholder notes on a background thread with an LLM, so pattern 1 can skip shared cards.
4. **Alert sender** (`consumer/sender.py`) reads `fraud-alerts` and POSTs each alert to the grader as soon as it arrives. After `EOS`, the detector writes a `DONE` message to `fraud-alerts`; when the sender reads it, every earlier alert has been sent, so it POSTs `/submit`.

| Pattern | What it catches |
|---|---|
| 1. Impossible travel | Consecutive in-person swipes on one card that need more than 900 km/h, unless a cardholder note explains it |
| 2. Card testing | 5 or more swipes under $2.00 on one card within any 10 minutes |
| 3. Test then cash-out | 1 or 2 swipes under $2.00, then a $500+ electronics or gift-card purchase within 15 minutes |
| 4. Merchant burst | 30+ distinct cards at one merchant in 5 minutes and at least 5x its normal rate (venues excluded around scheduled events) |

## Setup

1. **Docker Desktop:** Settings → Resources, set CPUs to 2 and memory to 4 GB. The memory caps in `docker-compose.yml` add up to about 3.9 GB.
2. **Secrets**, set in your shell (never in the code). Add to `~/.zshrc` (Mac) or `~/.bashrc` (Linux), then open a new terminal:
   ```
   export WS_TOKEN=<your stream token>
   export NVIDIA_API_KEY=<your NVIDIA key>   # optional: without it, notes are skipped
   ```
   Get the stream token from `http://8zbjmo41-data.pods.uvarc.io/token/<computing-id>` and an NVIDIA key from [build.nvidia.com](https://build.nvidia.com).

## Running it

Start each round with a clean stack, so Kafka and Redis don't hold the last round's data:

```
docker compose down -v
docker compose up
```

Rounds start at :00, :20 and :40 past every hour and last about 19 minutes. The stack waits for the next round, runs it, submits, and the producer and consumer exit.

## Changing the stream or grader URL

All URLs are environment variables in `docker-compose.yml`:

| Variable | Service | What it is |
|---|---|---|
| `WS_HOST` | producer | WebSocket server, e.g. `ws://8zbjmo41-data.pods.uvarc.io` |
| `WS_ENDPOINT` | producer | `practice`, or `production` for the one graded run |
| `GRADER_URL` | consumer | where `/alert` and `/submit` go |
| `STUDENT_ID` | consumer | computing ID sent in `/submit` |
| `LLM_MODEL` | consumer | NVIDIA model for notes, `nvidia/nemotron-3.5-lightning-30b-a3b` (NVIDIA retired the free Llama endpoints) |
| `LLM_DISABLE_THINKING` | consumer | `true`: the model answers directly instead of "thinking" first (under 1 s per note) |
| `LLM_REASONING_EFFORT` | consumer | optional, only for models that take this setting (e.g. `low`); unset by default |
| `KAFKA_BROKER`, `REDIS_HOST`, `REDIS_PORT` | both | service addresses inside the Docker network |

To point at a different server, change `WS_HOST` and `GRADER_URL` and run `docker compose up` again (images rebuild every time).

## Files

| File | What it does |
|---|---|
| `producer/main.py` | WebSocket → `swipes` topic (provided by the course; unchanged) |
| `consumer/main.py` | Detector loop: dedupe, route by message type, write alerts, handle `BOS`/`EOS`, metrics log |
| `consumer/detectors.py` | Patterns 1–4 |
| `consumer/notes.py` | LLM note reader and held pattern 1 alerts |
| `consumer/sender.py` | Sends alerts and the final submission to the grader |
| `consumer/common.py` | Shared log function, topic settings, time and distance helpers |

## Design summary

- **Topics:** `swipes` (1 partition, keyed by `card_id`, 1-hour retention) and `fraud-alerts` (1 partition, 1-hour retention). One partition and one consumer, so every message is read in order and the consumer sees every merchant's swipes (no second topic is needed for pattern 4).
- **Redis keys** (all with expiry times):
  - `seen:<txn_id>`: duplicate check, 5 minutes
  - `tiny:<card_id>`: swipes under $2.00, by event time (patterns 2 and 3), 10 minutes after the card's last tiny swipe
  - `inperson:<card_id>`: in-person swipes with location (pattern 1), 10 minutes after the last one
  - `merchant:<merchant_id>`: distinct cards by event time (pattern 4), 10 minutes after the last swipe
  - `pending:cashout`: big purchases waiting 30 simulated minutes for late tiny swipes (pattern 3)
  - `notes:<card_id>`, `note_pending:<card_id>`, `held_travel:<card_id>`: note results and pattern 1 alerts waiting on a note
- **Time:** every detector uses each message's `event_time`, never the computer's clock.

## Logs

Log files are written to `logs/` (mounted from this folder, so they survive `docker compose down`):

- `logs/producer-<endpoint>-<time>.log`: received, produced and delivered counts every 10 seconds
- `logs/consumer-<time>.log`: swipes, duplicates, notes, alerts written to `fraud-alerts` and alerts sent, per pattern, every 10 seconds, plus the `/submit` reply

After the graded run, also save the container output with `docker compose logs > logs/production-run.log`.
