"""Lakehouse orchestration: Bronze -> Silver -> Gold + data-quality gates.

Tables live under TAXI_LAKEHOUSE_DIR (default ./lakehouse) as Delta tables:
  bronze_trips / silver_trips / gold_daily_zone_revenue / gold_hourly_demand
  gold_payment_mix / gold_distance_bands / bronze_stream (streaming demo)
"""
import json
import os
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

from . import transforms
from .spark import lakehouse_dir


def _path(table: str) -> str:
    return os.path.join(os.path.abspath(lakehouse_dir()), table)


def _table_exists(spark: SparkSession, table: str) -> bool:
    return DeltaTable.isDeltaTable(spark, _path(table))


def bronze_load(spark: SparkSession, parquet_path: str, source_month: str) -> dict:
    """Append one raw monthly file to bronze (idempotent per source file).

    A file already ingested (same _source_file) is skipped, so re-running
    the pipeline never double-counts a month.
    """
    raw = spark.read.parquet(parquet_path)
    n_raw = raw.count()
    source_file = os.path.basename(parquet_path)
    bronze = (
        raw.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_source_month", F.lit(source_month))
    )
    if _table_exists(spark, "bronze_trips"):
        already = (
            spark.read.format("delta").load(_path("bronze_trips"))
            .select("_source_file").distinct().collect()
        )
        if any(r["_source_file"] == source_file for r in already):
            return {"source_file": source_file, "rows_read": n_raw, "rows_written": 0, "skipped": True}
    bronze.write.format("delta").mode("append").save(_path("bronze_trips"))
    return {"source_file": source_file, "rows_read": n_raw, "rows_written": n_raw, "skipped": False}


def silver_upsert(spark: SparkSession) -> dict:
    """Bronze -> Silver with Delta MERGE on row_hash (idempotent upsert)."""
    bronze = spark.read.format("delta").load(_path("bronze_trips"))
    n_bronze = bronze.count()
    cleaned = transforms.clean_silver(transforms.add_row_hash(bronze))
    n_clean = cleaned.count()
    if not _table_exists(spark, "silver_trips"):
        cleaned.write.format("delta").mode("overwrite").save(_path("silver_trips"))
        return {"bronze_rows": n_bronze, "silver_rows": n_clean, "inserted": n_clean, "updated": 0}
    silver = DeltaTable.forPath(spark, _path("silver_trips"))
    n_before = spark.read.format("delta").load(_path("silver_trips")).count()
    (
        silver.alias("t")
        .merge(cleaned.alias("s"), "t.row_hash = s.row_hash")
        .whenNotMatchedInsertAll()
        .execute()
    )
    n_silver = spark.read.format("delta").load(_path("silver_trips")).count()
    return {
        "bronze_rows": n_bronze,
        "silver_rows": n_silver,
        "inserted": n_silver - n_before,
        "updated": 0,
    }


def gold_build(spark: SparkSession, zones_path: str) -> dict:
    """Silver -> Gold: rebuild the four aggregate tables (full refresh)."""
    silver = spark.read.format("delta").load(_path("silver_trips"))
    zones = spark.read.csv(zones_path, header=True, inferSchema=True)
    tables = {
        "gold_daily_zone_revenue": transforms.gold_daily_zone_revenue(silver, zones),
        "gold_hourly_demand": transforms.gold_hourly_demand(silver),
        "gold_payment_mix": transforms.gold_payment_mix(silver),
        "gold_distance_bands": transforms.gold_distance_bands(silver),
    }
    out = {}
    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").save(_path(name))
        out[name] = spark.read.format("delta").load(_path(name)).count()
    return out


def quality_report(spark: SparkSession) -> dict:
    """Data-quality gates. Raises ValueError on any failed gate.

    Checks: bronze non-empty; silver has no null pickup datetimes, no
    negative totals, no duplicate row_hash; silver <= bronze (cleaning
    only removes rows); gold revenue reconciles with silver totals.
    """
    bronze = spark.read.format("delta").load(_path("bronze_trips"))
    silver = spark.read.format("delta").load(_path("silver_trips"))
    gold = spark.read.format("delta").load(_path("gold_daily_zone_revenue"))
    n_bronze = bronze.count()
    n_silver = silver.count()
    checks = {
        "bronze_rows": n_bronze,
        "silver_rows": n_silver,
        "rows_removed_by_cleaning": n_bronze - n_silver,
        "silver_null_pickup_datetime": silver.filter(F.col("tpep_pickup_datetime").isNull()).count(),
        "silver_negative_total_amount": silver.filter(F.col("total_amount") < 0).count(),
        "silver_duplicate_row_hash": n_silver - silver.select("row_hash").distinct().count(),
        "silver_null_passenger_count_after_fill": silver.filter(F.col("passenger_count").isNull()).count(),
        "gold_revenue": float(gold.agg(F.sum("total_revenue")).collect()[0][0]),
        "silver_total_amount": float(silver.agg(F.sum("total_amount")).collect()[0][0]),
    }
    checks["gold_silver_revenue_diff"] = round(
        checks["gold_revenue"] - checks["silver_total_amount"], 2
    )
    failures = []
    if n_bronze == 0:
        failures.append("bronze is empty")
    if checks["silver_null_pickup_datetime"] != 0:
        failures.append("silver has null pickup datetimes")
    if checks["silver_negative_total_amount"] != 0:
        failures.append("silver has negative total_amount")
    if checks["silver_duplicate_row_hash"] != 0:
        failures.append("silver has duplicate row_hash")
    if n_silver > n_bronze:
        failures.append("silver has more rows than bronze")
    if abs(checks["gold_silver_revenue_diff"]) > 0.01:
        failures.append("gold revenue does not reconcile with silver")
    checks["passed"] = not failures
    checks["failures"] = failures
    checks["generated_at"] = datetime.now(timezone.utc).isoformat()
    if failures:
        raise ValueError("Data-quality gates failed: " + "; ".join(failures))
    return checks


def write_report(report: dict, path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2, default=str)
