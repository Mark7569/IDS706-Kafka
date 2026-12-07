import json
import os
from datetime import datetime
from decimal import Decimal

import psycopg
from confluent_kafka import Consumer, KafkaException


CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS market_trades (
    event_id TEXT PRIMARY KEY,
    run_id UUID NOT NULL,
    source_event_id TEXT NOT NULL,
    source_timestamp TIMESTAMPTZ NOT NULL,
    replay_timestamp TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    price NUMERIC(28, 12) NOT NULL CHECK (price > 0),
    quantity NUMERIC(28, 12) NOT NULL CHECK (quantity > 0),
    taker_side TEXT NOT NULL CHECK (taker_side IN ('buy', 'sell')),
    source TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
)
"""

INSERT_EVENT = """
INSERT INTO market_trades (
    event_id, run_id, source_event_id,
    source_timestamp, replay_timestamp,
    symbol, price, quantity, taker_side, source
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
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
        connection.execute(CREATE_TABLE)
        connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_market_trades_symbol_time
            ON market_trades (symbol, source_timestamp)
        """)
        connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_market_trades_replay_time
            ON market_trades (replay_timestamp)
        """)

    consumer = Consumer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
        ),
        "group.id": "market-storage-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    consumer.subscribe([os.getenv("KAFKA_TOPIC", "market.trades")])

    processed = 0
    inserted = 0
    print(
        "Storage consumer started | group=market-storage-v1",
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

            values = (
                event["event_id"],
                event["run_id"],
                event["source_event_id"],
                datetime.fromisoformat(event["source_timestamp"]),
                datetime.fromisoformat(event["replay_timestamp"]),
                event["symbol"],
                Decimal(event["price"]),
                Decimal(event["quantity"]),
                event["taker_side"],
                event["source"],
            )

            # Commit the database transaction before the Kafka offset.
            with connection.transaction():
                result = connection.execute(INSERT_EVENT, values)
                new_rows = result.rowcount

            consumer.commit(message=message, asynchronous=False)

            processed += 1
            inserted += new_rows

            if processed % 100 == 0:
                print(
                    f"Processed={processed} inserted={inserted} "
                    f"duplicates={processed - inserted}",
                    flush=True,
                )

    except KeyboardInterrupt:
        print("Stopping storage consumer.", flush=True)
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
