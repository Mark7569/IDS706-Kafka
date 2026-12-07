import json
import os
from dataclasses import asdict
from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb
from confluent_kafka import Consumer, KafkaException

from sequence_model import ReturnModel


CREATE_STATE = """
CREATE TABLE IF NOT EXISTS sequence_model_state (
    run_id UUID NOT NULL,
    symbol TEXT NOT NULL,
    state JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, symbol)
)
"""

CREATE_SCORES = """
CREATE TABLE IF NOT EXISTS market_anomaly_scores (
    event_id TEXT PRIMARY KEY,
    run_id UUID NOT NULL,
    symbol TEXT NOT NULL,
    source_timestamp TIMESTAMPTZ NOT NULL,
    replay_timestamp TIMESTAMPTZ NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    previous_price DOUBLE PRECISION,
    predicted_price DOUBLE PRECISION,
    log_return DOUBLE PRECISION,
    expected_return DOUBLE PRECISION,
    expected_sigma DOUBLE PRECISION,
    z_score DOUBLE PRECISION,
    ready BOOLEAN NOT NULL,
    is_anomaly BOOLEAN NOT NULL,
    history_count BIGINT NOT NULL,
    scored_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
)
"""

INSERT_SCORE = """
INSERT INTO market_anomaly_scores (
    event_id, run_id, symbol,
    source_timestamp, replay_timestamp,
    price, previous_price, predicted_price,
    log_return, expected_return, expected_sigma,
    z_score, ready, is_anomaly, history_count
)
VALUES (
    %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s
)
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
        connection.execute(CREATE_STATE)
        connection.execute(CREATE_SCORES)
        connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_anomaly_run_symbol_time
            ON market_anomaly_scores (
                run_id, symbol, source_timestamp
            )
        """)

    consumer = Consumer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
        ),
        "group.id": "market-sequence-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    consumer.subscribe([os.getenv("KAFKA_TOPIC", "market.trades")])

    processed = 0
    scored = 0
    anomalies = 0

    print(
        "Sequence consumer started | group=market-sequence-v1 | "
        "warmup=30 returns | threshold=4",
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
            pair = (event["run_id"], event["symbol"])
            new_score = False
            new_anomaly = False

            # State and score are committed atomically.
            with connection.transaction():
                connection.execute(
                    """
                    INSERT INTO sequence_model_state (
                        run_id, symbol, state
                    )
                    VALUES (%s, %s, %s)
                    ON CONFLICT (run_id, symbol) DO NOTHING
                    """,
                    (*pair, Jsonb(asdict(ReturnModel()))),
                )

                state_row = connection.execute(
                    """
                    SELECT state
                    FROM sequence_model_state
                    WHERE run_id = %s AND symbol = %s
                    FOR UPDATE
                    """,
                    pair,
                ).fetchone()

                already_scored = connection.execute(
                    """
                    SELECT 1 FROM market_anomaly_scores
                    WHERE event_id = %s
                    """,
                    (event["event_id"],),
                ).fetchone()

                if already_scored is None:
                    model = ReturnModel(**state_row[0])
                    previous_price = model.previous_price
                    price = float(event["price"])
                    result = model.update(price)

                    connection.execute(
                        INSERT_SCORE,
                        (
                            event["event_id"],
                            event["run_id"],
                            event["symbol"],
                            datetime.fromisoformat(
                                event["source_timestamp"]
                            ),
                            datetime.fromisoformat(
                                event["replay_timestamp"]
                            ),
                            price,
                            previous_price,
                            result["predicted_price"],
                            result["log_return"],
                            result["expected_return"],
                            result["expected_sigma"],
                            result["z_score"],
                            result["ready"],
                            result["is_anomaly"],
                            result["history_count"],
                        ),
                    )

                    connection.execute(
                        """
                        UPDATE sequence_model_state
                        SET state = %s,
                            updated_at = clock_timestamp()
                        WHERE run_id = %s AND symbol = %s
                        """,
                        (Jsonb(asdict(model)), *pair),
                    )

                    new_score = True
                    new_anomaly = result["is_anomaly"]

            consumer.commit(message=message, asynchronous=False)

            processed += 1
            scored += int(new_score)
            anomalies += int(new_anomaly)

            if processed % 100 == 0:
                print(
                    f"Processed={processed} scored={scored} "
                    f"anomalies={anomalies} "
                    f"duplicates={processed - scored}",
                    flush=True,
                )

    except KeyboardInterrupt:
        print("Stopping sequence consumer.", flush=True)
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
