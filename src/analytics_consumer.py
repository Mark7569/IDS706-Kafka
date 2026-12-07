import json
import os
from datetime import datetime, timezone
from decimal import Decimal

import psycopg
from confluent_kafka import Consumer, KafkaException


CREATE_STATS = """
CREATE TABLE IF NOT EXISTS market_minute_stats (
    run_id UUID NOT NULL,
    symbol TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL,
    volume NUMERIC(38, 12) NOT NULL,
    notional NUMERIC(56, 24) NOT NULL,
    buy_volume NUMERIC(38, 12) NOT NULL,
    vwap NUMERIC(28, 12)
        GENERATED ALWAYS AS (
            notional / NULLIF(volume, 0)
        ) STORED,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, symbol, window_start)
)
"""

CREATE_DEDUP = """
CREATE TABLE IF NOT EXISTS analytics_processed_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
)
"""

UPSERT_STATS = """
INSERT INTO market_minute_stats (
    run_id, symbol, window_start,
    event_count, volume, notional, buy_volume
)
VALUES (%s, %s, %s, 1, %s, %s, %s)
ON CONFLICT (run_id, symbol, window_start)
DO UPDATE SET
    event_count = market_minute_stats.event_count + 1,
    volume = market_minute_stats.volume + EXCLUDED.volume,
    notional = market_minute_stats.notional + EXCLUDED.notional,
    buy_volume = market_minute_stats.buy_volume + EXCLUDED.buy_volume,
    updated_at = clock_timestamp()
"""


def main():
    connection = psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=15,
        autocommit=True,
    )

    with connection.transaction():
        connection.execute(CREATE_STATS)
        connection.execute(CREATE_DEDUP)

    consumer = Consumer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
        ),
        "group.id": "market-analytics-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    consumer.subscribe([os.getenv("KAFKA_TOPIC", "market.trades")])

    processed = 0
    updated = 0
    print(
        "Analytics started | group=market-analytics-v1 | "
        "window=1 minute of historical event time",
        flush=True,
    )

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            event = json.loads(message.value().decode("utf-8"))
            timestamp = datetime.fromisoformat(
                event["source_timestamp"]
            )
            if timestamp.tzinfo is None:
                raise ValueError("Source timestamp must include timezone")

            window_start = timestamp.astimezone(timezone.utc).replace(
                second=0, microsecond=0
            )
            price = Decimal(event["price"])
            quantity = Decimal(event["quantity"])
            side = event["taker_side"]

            if (
                not price.is_finite()
                or not quantity.is_finite()
                or price <= 0
                or quantity <= 0
            ):
                raise ValueError("Invalid price or quantity")
            if side not in {"buy", "sell"}:
                raise ValueError("Invalid taker side")

            buy_volume = quantity if side == "buy" else Decimal("0")

            # Deduplication and aggregation commit together.
            with connection.transaction():
                new_event = connection.execute(
                    """
                    INSERT INTO analytics_processed_events (event_id)
                    VALUES (%s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (event["event_id"],),
                ).fetchone()

                if new_event is not None:
                    connection.execute(
                        UPSERT_STATS,
                        (
                            event["run_id"],
                            event["symbol"],
                            window_start,
                            quantity,
                            price * quantity,
                            buy_volume,
                        ),
                    )

            # Acknowledge Kafka only after the database commit.
            consumer.commit(message=message, asynchronous=False)

            processed += 1
            updated += int(new_event is not None)
            if processed % 100 == 0:
                print(
                    f"Processed={processed} aggregated={updated} "
                    f"duplicates={processed - updated}",
                    flush=True,
                )

    except KeyboardInterrupt:
        print("Stopping analytics consumer.", flush=True)
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
