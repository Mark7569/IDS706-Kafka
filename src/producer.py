import csv
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer


def main():
    topic = os.getenv("KAFKA_TOPIC", "market.trades")
    data_path = Path(
        os.getenv("DATA_PATH", "/app/data/historical_trades.csv")
    )
    rate = float(os.getenv("EVENTS_PER_SECOND", "5"))
    repeat = os.getenv("REPLAY_LOOP", "true").lower() == "true"

    if rate <= 0:
        raise ValueError("EVENTS_PER_SECOND must be positive")
    if not data_path.is_file():
        raise FileNotFoundError(f"Missing dataset: {data_path}")

    producer = Producer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
        ),
        "client.id": "market-replay-producer",
        "enable.idempotence": True,
        "acks": "all",
        "delivery.timeout.ms": 120000,
    })

    metadata = producer.list_topics(timeout=30)
    topic_metadata = metadata.topics.get(topic)
    if topic_metadata is None or topic_metadata.error is not None:
        raise RuntimeError(f"Kafka topic is unavailable: {topic}")

    stats = {"delivered": 0, "failed": 0}
    submitted = 0
    cycle = 0
    started = time.monotonic()

    def delivery_report(error, message):
        if error is not None:
            stats["failed"] += 1
            print(f"DELIVERY ERROR: {error}", flush=True)
        else:
            stats["delivered"] += 1
            if stats["delivered"] % 100 == 0:
                print(
                    f"Delivered={stats['delivered']} "
                    f"failed={stats['failed']} "
                    f"elapsed={time.monotonic() - started:.1f}s",
                    flush=True,
                )

    try:
        while True:
            cycle += 1
            run_id = str(uuid.uuid4())
            cycle_count = 0

            print(
                f"Starting HISTORICAL REPLAY | cycle={cycle} | "
                f"run_id={run_id} | rate={rate}/second | loop={repeat}",
                flush=True,
            )

            with data_path.open(newline="") as handle:
                for row in csv.DictReader(handle):
                    if stats["failed"]:
                        raise RuntimeError("Stopping after delivery failure")

                    event = {
                        "event_id": f"{run_id}:{row['source_event_id']}",
                        "run_id": run_id,
                        "source_event_id": row["source_event_id"],
                        "source_timestamp": row["source_timestamp"],
                        "replay_timestamp": datetime.now(
                            timezone.utc
                        ).isoformat(),
                        "symbol": row["symbol"],
                        "price": row["price"],
                        "quantity": row["quantity"],
                        "taker_side": row["taker_side"],
                        "source": row["source"],
                    }

                    payload = json.dumps(event).encode("utf-8")
                    while True:
                        try:
                            producer.produce(
                                topic=topic,
                                key=event["symbol"].encode("utf-8"),
                                value=payload,
                                on_delivery=delivery_report,
                            )
                            break
                        except BufferError:
                            producer.poll(0.5)

                    submitted += 1
                    cycle_count += 1
                    producer.poll(0)
                    time.sleep(1 / rate)

            remaining = producer.flush(30)
            if remaining or stats["failed"]:
                raise RuntimeError("Replay cycle has undelivered events")
            if cycle_count == 0:
                raise RuntimeError("Dataset contains no events")

            print(
                f"Completed cycle={cycle} | events={cycle_count}",
                flush=True,
            )

            if not repeat:
                break
            time.sleep(2)

    except KeyboardInterrupt:
        print("Stopping replay; flushing pending events.", flush=True)
    finally:
        remaining = producer.flush(30)
        print(
            f"Final: submitted={submitted}, "
            f"delivered={stats['delivered']}, "
            f"failed={stats['failed']}, pending={remaining}",
            flush=True,
        )
        if remaining or stats["failed"]:
            raise RuntimeError("Some events were not delivered")


if __name__ == "__main__":
    main()
