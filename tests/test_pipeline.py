"""End-to-end test: Bronze -> Silver -> Gold + DQ gates on a real 5k sample."""
import json
import os

import pyarrow.parquet as pq
import pytest

from taxi_lakehouse import pipeline_stages as stages
from taxi_lakehouse.streaming import stream_trip_events

JAN = os.path.join(
    os.path.dirname(__file__), "..", "data", "raw", "yellow_tripdata_2024-01.parquet"
)
ZONES = os.path.join(
    os.path.dirname(__file__), "..", "data", "raw", "taxi_zone_lookup.csv"
)


@pytest.fixture(scope="module")
def sample_parquet(tmp_path_factory):
    """Deterministic 5,000-row sample of the real January file."""
    out = str(tmp_path_factory.mktemp("sample") / "sample.parquet")
    table = pq.read_table(JAN).slice(0, 5000)
    pq.write_table(table, out)
    return out


def test_end_to_end_sample(spark, sample_parquet, tmp_path, monkeypatch):
    monkeypatch.setenv("TAXI_LAKEHOUSE_DIR", str(tmp_path / "lakehouse"))
    bronze = stages.bronze_load(spark, sample_parquet, "2024-01")
    assert bronze["rows_read"] == 5000
    assert bronze["rows_written"] == 5000
    # Idempotency: re-ingesting the same file writes nothing.
    again = stages.bronze_load(spark, sample_parquet, "2024-01")
    assert again["skipped"] is True
    assert again["rows_written"] == 0

    silver = stages.silver_upsert(spark)
    assert 0 < silver["silver_rows"] <= 5000
    assert silver["inserted"] == silver["silver_rows"]
    # Idempotency: re-running the MERGE inserts nothing new.
    silver2 = stages.silver_upsert(spark)
    assert silver2["inserted"] == 0
    assert silver2["silver_rows"] == silver["silver_rows"]

    gold = stages.gold_build(spark, ZONES)
    assert all(n > 0 for n in gold.values())

    report = stages.quality_report(spark)
    assert report["passed"] is True
    assert report["failures"] == []
    assert report["bronze_rows"] == 5000
    assert abs(report["gold_silver_revenue_diff"]) <= 0.01


def test_streaming_ingest(spark, sample_parquet, tmp_path, monkeypatch):
    """Kafka-style demo: 20 JSON events -> Delta bronze_stream table."""
    monkeypatch.setenv("TAXI_LAKEHOUSE_DIR", str(tmp_path / "lakehouse"))
    rows = pq.read_table(sample_parquet).slice(0, 20).to_pylist()
    stream_in = tmp_path / "stream_in"
    stream_in.mkdir()
    cols = [
        "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
        "payment_type", "fare_amount", "tip_amount", "total_amount",
    ]
    with open(stream_in / "batch_0000.json", "w", encoding="utf-8") as fh:
        for row in rows:
            event = {
                k: (v.isoformat() if hasattr(v, "isoformat") else v)
                for k, v in row.items() if k in cols
            }
            fh.write(json.dumps(event) + "\n")
    out = stream_trip_events(spark, str(stream_in))
    assert out.count() == 20
    assert out.filter("tpep_pickup_datetime IS NULL").count() == 0
