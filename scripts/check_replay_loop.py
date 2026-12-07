import csv
import json
import os
import selectors
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic


def main():
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic = f"replay-check-{uuid.uuid4().hex[:12]}"
    admin = AdminClient({"bootstrap.servers": broker})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(30)

    process = None
    consumer = None

    try:
        with tempfile.TemporaryDirectory() as folder:
            sample = Path(folder) / "sample.csv"
            with open("/app/data/historical_trades.csv", newline="") as source:
                reader = csv.DictReader(source)
                rows = []
                for row in reader:
                    rows.append(row)
                    if len(rows) == 10:
                        break

                if len(rows) != 10:
                    raise RuntimeError("Expected at least 10 source events")

                with sample.open("w", newline="") as output:
                    writer = csv.DictWriter(
                        output, fieldnames=reader.fieldnames
                    )
                    writer.writeheader()
                    writer.writerows(rows)

            env = dict(os.environ)
            env.update({
                "KAFKA_TOPIC": topic,
                "DATA_PATH": str(sample),
                "EVENTS_PER_SECOND": "10",
                "REPLAY_LOOP": "true",
                "PYTHONUNBUFFERED": "1",
            })

            process = subprocess.Popen(
                [sys.executable, "/app/src/producer.py"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )

            selector = selectors.DefaultSelector()
            selector.register(process.stdout, selectors.EVENT_READ)
            output = ""
            deadline = time.monotonic() + 45

            while "Completed cycle=2 | events=10" not in output:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"Replay test timed out:\n{output}")
                if selector.select(timeout=1):
                    chunk = os.read(process.stdout.fileno(), 65536)
                    if not chunk:
                        raise RuntimeError(
                            f"Producer exited before cycle 2:\n{output}"
                        )
                    output += chunk.decode("utf-8")
            selector.close()

            process.send_signal(signal.SIGINT)
            remaining, _ = process.communicate(timeout=35)
            output += remaining.decode("utf-8")
            if process.returncode != 0:
                raise RuntimeError(output)

            consumer = Consumer({
                "bootstrap.servers": broker,
                "group.id": topic,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            })
            consumer.subscribe([topic])
            events = []
            deadline = time.monotonic() + 30

            while len(events) < 20:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Timed out reading test events")
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                events.append(json.loads(message.value()))

            runs = {}
            for event in events:
                runs.setdefault(event["run_id"], []).append(event)

            assert len(runs) == 2, "Expected two distinct run IDs"
            assert all(len(items) == 10 for items in runs.values())
            assert len({e["event_id"] for e in events}) == 20

            expected = {row["source_event_id"] for row in rows}
            for items in runs.values():
                assert {e["source_event_id"] for e in items} == expected

            print("PASS: Two replay cycles completed.")
            print("PASS: Each cycle delivered all 10 sample events.")
            print("PASS: Run IDs differ; all 20 event IDs are unique.")
            print("PASS: Both cycles replayed the same source sample.")

    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.communicate()
        if consumer is not None:
            consumer.close()
        admin.delete_topics([topic])[topic].result(30)
        print("Temporary test topic deleted.")


if __name__ == "__main__":
    main()
