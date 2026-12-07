# Market Replay Monitor

**Public dashboard:** https://conference-effective-david-existence.trycloudflare.com

A real-time Kafka pipeline that replays historical cryptocurrency aggregate
trades, stores events in PostgreSQL, computes streaming statistics, and
displays results in Streamlit.

## Purpose

Monitor historical price movements, volume, and taker buying/selling
activity as events arrive. Compare aggregate trade prices with continuously
updated minute-level volume-weighted average prices (VWAP).

This is repeated historical replay, not current market data.

## Architecture

```mermaid
flowchart TD
    A["Historical CSV replay producer"] --> B["Kafka: market.trades"]
    B --> C["Storage consumer"]
    B --> D["Analytics consumer"]
    B --> I["Sequence model consumer"]
    I --> J["PostgreSQL: scores and model state"]
    J --> G
    C --> E["PostgreSQL: market_trades"]
    D --> F["PostgreSQL: market_minute_stats"]
    E --> G["Streamlit dashboard"]
    F --> G
    G --> H["Public HTTPS tunnel"]
```

Consumer groups:

- `market-storage-v1`: stores raw events.
- `market-analytics-v1`: computes and stores minute-level statistics.

Separate groups allow both consumers to receive the complete event stream.

The topic uses three partitions and replication factor one.
The message key is the trading symbol, routing events for the same symbol
to the same partition and preserving their partition order.

## Data source

Binance public spot aggregate trade archives:

- Historical date: January 1, 2024, UTC.
- Symbols: BTCUSDT and ETHUSDT.
- Sample: first 10,000 aggregate trade records per symbol.
- Total: 20,000 records, merged by historical timestamp.

An aggregate trade record may represent multiple underlying executions.
Event counts are aggregate trade record counts, not individual executions.
Results describe the selected sample, not the entire market or day.

`scripts/download_data.py` downloads the data, checks unique source IDs
and positive prices/quantities, and generates `data/source_manifest.json`
with source URLs and archive SHA-256 hashes.

## Event schema

| Field | Meaning |
|---|---|
| event_id | Replay run ID combined with source event ID |
| run_id | Unique identifier for a replay cycle |
| source_event_id | Symbol combined with source aggregate trade ID |
| source_timestamp | Original historical event time in UTC |
| replay_timestamp | Actual producer send time in UTC |
| symbol | Trading pair |
| price | Historical price in USDT |
| quantity | Base-asset quantity |
| taker_side | Buy or sell, inferred from the buyer-maker flag |
| source | Source dataset identifier |

Prices and quantities are serialized as decimal strings and stored in
PostgreSQL NUMERIC columns. Raw events also have an ingestion timestamp.

## Setup

Requirements: Docker with Docker Compose, Python 3, and internet access.

```bash
git clone https://github.com/Mark7569/IDS706-Kafka.git
cd IDS706-Kafka
cp .env.example .env
```

Replace the placeholder password in `.env` with a local password.
Never commit `.env`.

```bash
python3 scripts/download_data.py
docker compose up -d --build
docker compose ps -a
docker compose port dashboard 8501
```

Open http://127.0.0.1:58832 with the current Compose configuration.
If this host port is occupied, change the dashboard host-port mapping
in `compose.yaml` and use the new address.

`kafka-init` initializes volume permissions.
`topic-init` creates the Kafka topic if needed.
These one-time services should finish with `Exited (0)`.

## Stream processing

The analytics consumer updates one-minute historical event-time buckets
keyed by replay run, symbol, and window start.

Persisted results include:

- Aggregate trade event count.
- Base-asset volume.
- Quote-asset notional: sum of price multiplied by quantity.
- Taker buy volume.
- VWAP: total notional divided by total volume.

VWAP is a stored generated database column. The dashboard reads these
persisted streaming results.

Windows update as events arrive, including late events assigned to earlier
minutes. There is no watermark-based window finalization. Current values
represent the events processed so far.

## Replay behavior

The producer sends approximately five events per second.
A 20,000-event cycle takes roughly 67 minutes plus processing overhead.

`REPLAY_LOOP=true` repeats the sample with a new run ID each cycle.
Original historical timestamps remain unchanged.

The dashboard follows the latest run by default. Disable
"Follow latest replay run" to inspect an earlier run.
Restarting the producer begins a new run from the start of the sample.

## Reliability

Kafka offsets are committed only after successful database writes.

The raw table uses event_id as a primary key.
Analytics deduplication and aggregate updates occur in one database
transaction, preventing repeated deliveries from double-counting.

The design uses at-least-once consumption with idempotent database effects,
not distributed exactly-once transactions.

Kafka and PostgreSQL data persist in Docker volumes.

## Dashboard

The page refreshes every three seconds and provides:

- Event count, volume, latest historical price, and run VWAP.
- Historical price with stored minute VWAP.
- Volume by historical minute.
- Taker buy/sell volume by historical minute.
- A table of persisted streaming results.
- Replay-run and trading-pair controls.

BTC and ETH volumes are displayed separately because their units differ.

## Validation completed

A paused-stream reconciliation produced:

| Check | Result |
|---|---:|
| Raw events | 3,559 |
| Analytics processed-event IDs | 3,559 |
| Sum of aggregate event counts | 3,559 |
| Mismatched windows | 0 |

The reconciliation checked event counts, volume, notional, buy volume,
and VWAP against independent calculations from raw events.

Charts, tables, pair selection, and automatic refresh were checked
in the browser. Public access was verified on a phone using mobile data.

The sequential modeling extension is integrated and visible through
the public dashboard. Five model unit tests passed. Producer looping
and consumer restart checks are documented below. Dashboard following
across a natural full-length cycle remains a manual check.

## Public access

The application runs locally through a Cloudflare Quick Tunnel:

```bash
cloudflared tunnel --url http://127.0.0.1:58832
```

On macOS, prevent idle sleep during the demonstration:

```bash
caffeinate -i
```

The computer, Docker services, and tunnel must remain running.
The temporary public URL may change when the tunnel restarts.
This is a demonstration endpoint, not permanent cloud hosting.

## Operational commands

```bash
docker compose logs --tail=20 producer
docker compose logs --tail=20 storage-consumer
docker compose logs --tail=20 analytics-consumer
docker compose logs --tail=20 dashboard
```

Stop services while retaining stored data:

```bash
docker compose down
```

## Limitations

- Single Kafka broker without broker-level high availability.
- Historical sample replayed at a fixed event rate.
- Records accumulate across replay cycles.
- Price chart displays the latest 2,000 events for the selected run and pair.
- Independent consumers may temporarily differ in processing progress.
- Public availability depends on the local host and temporary tunnel.


## Sequential modeling extension

A third Kafka consumer, using group `market-sequence-v1`, maintains an
online exponentially weighted log-return model for each replay run and
trading pair.

Before incorporating an event, the model predicts its price from the
previous price and the prior estimated mean return. It scores the observed
log return against the prior mean and standard deviation, then updates its
state. This prevents the current event from influencing its own baseline.

Configuration:

- Exponential update weight: 0.05.
- Warmup: 30 prior returns.
- Minimum return standard deviation: 0.00001.
- Candidate threshold: absolute z-score of at least 4.

Scores are stored in `market_anomaly_scores`. Model state is stored in
`sequence_model_state`. Score insertion and state updates occur in one
transaction; already-scored event IDs are skipped on redelivery.

The dashboard displays predictions, anomaly markers, score thresholds,
candidate records, and mean absolute prediction error against a last-price
baseline. Both MAEs use the same eligible events.

### Observed result snapshot

A BTC dashboard snapshot showed 3,527 eligible events and three anomaly
candidates, a candidate rate of approximately 0.085%.

Model MAE was 0.053258 USDT, compared with 0.050230 USDT for the last-price
baseline. The model error was approximately 6.0% higher in this snapshot.
This does not demonstrate a forecasting improvement over the baseline.

The extension demonstrates sequential scoring, persistent state, and
integration with the live pipeline. Candidate labels indicate unusual
changes relative to recent history, not verified market anomalies.
There are no labeled anomalies for estimating precision or recall.
The threshold is a demonstration setting, not a calibrated probability.

Repeated replay cycles reuse the same historical sample and do not provide
independent evaluation evidence.

### Model tests

Five unit tests passed, covering warmup, constant-price behavior,
score-before-update behavior, state restoration, and invalid inputs.

Run them from the repository root:

    docker compose run --rm --no-deps -v "$PWD:/workspace:ro" -w /workspace --entrypoint python model-consumer -m unittest discover -s tests -v



## Replay and restart verification

### Two-cycle Kafka integration check

`scripts/check_replay_loop.py` replayed a 10-record sample through an
isolated Kafka topic for two cycles.

Verified results:

- Both cycles completed.
- Each cycle delivered all 10 source records.
- The cycles used different run IDs.
- All 20 event IDs were unique.
- Both cycles contained the same source sample.
- The temporary topic was deleted after the test.

Run the check with:

    docker compose run --rm --no-deps -v "$PWD/scripts:/checks:ro" --entrypoint python producer /checks/check_replay_loop.py

### Consumer restart check

With the producer paused, all three consumer groups caught up to offset
20,605 on the populated partition. The other two partitions were empty.

Database snapshots taken before and after restarting all three consumers
were identical, including aggregate and model-state fingerprints.

Evidence:

- `scripts/recovery_snapshot.sql`
- `docs/recovery_before.txt`
- `docs/recovery_after.txt`

The producer reported a message delivery timeout after the pause and
exited. Its log showed 7,163 submitted, 7,162 acknowledged deliveries,
and one delivery failure. Broker acceptance of the timed-out message
was not independently established.

After manually restarting the producer, a new replay run delivered events
successfully. Raw events, aggregated event counts, and model scores all
reached 20,799, confirming resumed consumer processing.

The producer now uses `restart: unless-stopped`. A restart begins a new
replay run from the start of the sample; it is not exact-position recovery.
The restart policy itself has not been fault-injection tested.

These checks do not establish recovery from every failure scenario or
lossless delivery during arbitrary outages.
