"""Simulate a Kafka topic: sample real trips and drop them as JSON batches.

Usage: python scripts/produce_stream_events.py [--events 200] [--batches 4]
Writes data/stream_in/batch_0000.json ... (one JSON object per line).
In production these files are the Kafka topic `yellow-trips`; the
streaming query in src/taxi_lakehouse/streaming.py only changes its source.
"""
import argparse
import json
import os
import random

import pyarrow.parquet as pq

HERE = os.path.dirname(__file__)
ROOT = os.path.abspath(os.path.join(HERE, ".."))
COLS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=200)
    parser.add_argument("--batches", type=int, default=4)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()

    table = pq.read_table(
        os.path.join(ROOT, "data", "raw", "yellow_tripdata_2024-01.parquet"),
        columns=COLS,
    ).to_pylist()
    rng = random.Random(args.seed)
    sample = rng.sample(table, args.events)
    out_dir = os.path.join(ROOT, "data", "stream_in")
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        os.remove(os.path.join(out_dir, f))
    per_batch = args.events // args.batches
    for b in range(args.batches):
        chunk = sample[b * per_batch : (b + 1) * per_batch]
        path = os.path.join(out_dir, f"batch_{b:04d}.json")
        with open(path, "w", encoding="utf-8") as fh:
            for row in chunk:
                row = {
                    k: (v.isoformat() if hasattr(v, "isoformat") else v)
                    for k, v in row.items()
                }
                fh.write(json.dumps(row) + "\n")
    print(f"wrote {args.events} events in {args.batches} batches to {out_dir}")


if __name__ == "__main__":
    main()
