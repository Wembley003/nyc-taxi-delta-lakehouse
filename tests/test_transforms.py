"""Unit tests for the pure transforms (Bronze -> Silver -> Gold).

Note: test DataFrames are built from small parquet files written with
pyarrow, not from spark.createDataFrame with Python objects — the sandbox
cannot run Spark Python workers (the JVM<->Python daemon socket breaks),
so every DataFrame here comes from a file Spark reads on the JVM side.
"""
import os
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

from taxi_lakehouse import transforms

RAW_SCHEMA = pa.schema(
    [
        ("VendorID", pa.int64()),
        ("tpep_pickup_datetime", pa.timestamp("us")),
        ("tpep_dropoff_datetime", pa.timestamp("us")),
        ("passenger_count", pa.int64()),
        ("trip_distance", pa.float64()),
        ("RatecodeID", pa.int64()),
        ("store_and_fwd_flag", pa.string()),
        ("PULocationID", pa.int64()),
        ("DOLocationID", pa.int64()),
        ("payment_type", pa.int64()),
        ("fare_amount", pa.float64()),
        ("extra", pa.float64()),
        ("mta_tax", pa.float64()),
        ("tip_amount", pa.float64()),
        ("tolls_amount", pa.float64()),
        ("improvement_surcharge", pa.float64()),
        ("total_amount", pa.float64()),
        ("congestion_surcharge", pa.float64()),
        ("Airport_fee", pa.float64()),
    ]
)


def _raw_row(**over):
    row = {
        "VendorID": 2,
        "tpep_pickup_datetime": datetime(2024, 1, 5, 8, 0, 0),
        "tpep_dropoff_datetime": datetime(2024, 1, 5, 8, 20, 0),
        "passenger_count": 1,
        "trip_distance": 3.0,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 237,
        "payment_type": 1,
        "fare_amount": 12.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 2.5,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 17.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }
    row.update(over)
    return row


def _raw_df(spark, tmp_path, rows, name="fixture.parquet"):
    path = os.path.join(str(tmp_path), name)
    pq.write_table(pa.Table.from_pylist(rows, schema=RAW_SCHEMA), path)
    return spark.read.parquet(path)


def _zones_df(spark, tmp_path):
    path = os.path.join(str(tmp_path), "zones.parquet")
    table = pa.Table.from_pylist(
        [
            {"LocationID": 161, "Zone": "Midtown Center", "Borough": "Manhattan"},
            {"LocationID": 237, "Zone": "Upper East Side South", "Borough": "Manhattan"},
        ],
        schema=pa.schema(
            [
                ("LocationID", pa.int64()),
                ("Zone", pa.string()),
                ("Borough", pa.string()),
            ]
        ),
    )
    pq.write_table(table, path)
    return spark.read.parquet(path)


def test_clean_silver_filters_invalid_and_dedups(spark, tmp_path):
    valid = _raw_row()
    dup = _raw_row()  # exact duplicate of valid
    zero_distance = _raw_row(trip_distance=0.0)
    bad_times = _raw_row(tpep_dropoff_datetime=datetime(2024, 1, 5, 7, 59, 0))
    negative_fare = _raw_row(fare_amount=-5.0)
    nulls = _raw_row(passenger_count=None, payment_type=None)
    df = _raw_df(spark, tmp_path, [valid, dup, zero_distance, bad_times, negative_fare, nulls])
    cleaned = transforms.clean_silver(transforms.add_row_hash(df)).collect()
    # valid (deduped to 1) + nulls row = 2 rows
    assert len(cleaned) == 2
    assert all(r["passenger_count"] == 1 for r in cleaned)
    assert all(r["payment_type"] in (1, 5) for r in cleaned)
    assert any(r["payment_type"] == 5 for r in cleaned)  # null filled as Unknown


def test_clean_silver_derived_columns(spark, tmp_path):
    df = _raw_df(spark, tmp_path, [_raw_row()])
    row = transforms.clean_silver(transforms.add_row_hash(df)).collect()[0]
    assert abs(row["trip_duration_min"] - 20.0) < 1e-6
    assert abs(row["avg_speed_mph"] - 9.0) < 1e-6  # 3 mi in 20 min
    assert abs(row["tip_pct"] - 2.5 / 12.0) < 1e-9
    assert str(row["pickup_date"]) == "2024-01-05"
    assert row["pickup_hour"] == 8


def test_gold_aggregates_math(spark, tmp_path):
    rows = [
        _raw_row(PULocationID=161, fare_amount=10.0, tip_amount=2.0, total_amount=13.0),
        _raw_row(PULocationID=161, fare_amount=20.0, tip_amount=0.0, total_amount=23.0,
                 tpep_pickup_datetime=datetime(2024, 1, 5, 9, 0, 0),
                 tpep_dropoff_datetime=datetime(2024, 1, 5, 9, 30, 0)),
        _raw_row(PULocationID=237, fare_amount=10.0, tip_amount=5.0, total_amount=16.0,
                 payment_type=2),
    ]
    silver = transforms.clean_silver(transforms.add_row_hash(_raw_df(spark, tmp_path, rows)))
    zones = _zones_df(spark, tmp_path)
    daily = transforms.gold_daily_zone_revenue(silver, zones).collect()
    assert len(daily) == 2
    zone161 = [r for r in daily if r["PULocationID"] == 161][0]
    assert zone161["trips"] == 2
    assert abs(zone161["total_revenue"] - 36.0) < 1e-6
    assert abs(zone161["avg_fare"] - 15.0) < 1e-6

    hourly = transforms.gold_hourly_demand(silver).collect()
    assert sum(r["trips"] for r in hourly) == 3

    mix = transforms.gold_payment_mix(silver).collect()
    assert len(mix) == 2
    assert abs(sum(r["share"] for r in mix) - 1.0) < 1e-6

    bands = transforms.gold_distance_bands(silver).collect()
    assert sum(r["trips"] for r in bands) == 3
    assert all(r["distance_band"] == "3-5 mi" for r in bands)
