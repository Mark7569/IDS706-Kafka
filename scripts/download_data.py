import csv
import hashlib
import io
import json
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parents[1] / "data"
DATA_DIR.mkdir(exist_ok=True)

DATE = "2024-01-01"
SYMBOLS = ["BTCUSDT", "ETHUSDT"]
LIMIT_PER_SYMBOL = 10000

events = []
sources = []

for symbol in SYMBOLS:
    filename = f"{symbol}-aggTrades-{DATE}.zip"
    url = (
        "https://data.binance.vision/data/spot/daily/aggTrades/"
        f"{symbol}/{filename}"
    )

    print(f"Downloading {symbol}...", flush=True)
    request = urllib.request.Request(
        url, headers={"User-Agent": "IDS706-Educational-Project"}
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        archive_bytes = response.read()

    count = 0
    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        csv_name = next(
            name for name in archive.namelist() if name.endswith(".csv")
        )
        with archive.open(csv_name) as raw:
            reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8"))
            for row in reader:
                if not row or not row[0].isdigit():
                    continue

                # Historical aggTrades columns:
                # id, price, quantity, first_id, last_id,
                # timestamp_ms, buyer_is_maker, best_match
                aggregate_id = row[0]
                price = row[1]
                quantity = row[2]
                timestamp_ms = int(row[5])
                buyer_is_maker = row[6].lower()

                if float(price) <= 0 or float(quantity) <= 0:
                    raise ValueError(f"Invalid price or quantity: {row}")
                if buyer_is_maker not in {"true", "false"}:
                    raise ValueError(f"Invalid maker flag: {row}")

                timestamp = datetime.fromtimestamp(
                    timestamp_ms / 1000, tz=timezone.utc
                ).isoformat()

                events.append({
                    "source_event_id": f"{symbol}-{aggregate_id}",
                    "source_timestamp": timestamp,
                    "symbol": symbol,
                    "price": price,
                    "quantity": quantity,
                    "taker_side": (
                        "sell" if buyer_is_maker == "true" else "buy"
                    ),
                    "source": "binance_spot_aggTrades",
                })

                count += 1
                if count >= LIMIT_PER_SYMBOL:
                    break

    if count < LIMIT_PER_SYMBOL:
        raise ValueError(f"{symbol}: only {count} records available")

    sources.append({
        "symbol": symbol,
        "date": DATE,
        "url": url,
        "archive_sha256": hashlib.sha256(archive_bytes).hexdigest(),
        "selected_rows": count,
        "selection": "First 10000 aggregate trade records of the UTC day",
    })
    print(f"{symbol}: {count:,} records prepared.", flush=True)

events.sort(
    key=lambda event: (
        event["source_timestamp"],
        event["source_event_id"],
    )
)

ids = [event["source_event_id"] for event in events]
if len(ids) != len(set(ids)):
    raise ValueError("Duplicate source event IDs found")

output = DATA_DIR / "historical_trades.csv"
with output.open("w", newline="") as handle:
    writer = csv.DictWriter(handle, fieldnames=list(events[0]))
    writer.writeheader()
    writer.writerows(events)

manifest = {
    "dataset_type": "Historical aggregate trades; not live prices",
    "total_rows": len(events),
    "sources": sources,
}
(DATA_DIR / "source_manifest.json").write_text(
    json.dumps(manifest, indent=2) + "\n"
)

print(f"\nSaved {len(events):,} events to {output}")
print("Validation passed: unique IDs and positive prices/quantities.")
print("\nFirst event:")
print(json.dumps(events[0], indent=2))
