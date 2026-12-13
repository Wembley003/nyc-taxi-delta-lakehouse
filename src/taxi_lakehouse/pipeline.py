"""CLI entry point: python -m taxi_lakehouse.pipeline [--months ...] [--skip-quality]

Runs Bronze -> Silver -> Gold and the data-quality gates, then prints a
JSON summary with real row counts. Idempotent: re-running skips months
already ingested and MERGEs silver without duplicating rows.
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from taxi_lakehouse import pipeline_stages as stages
from taxi_lakehouse.spark import build_spark

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "data", "raw")


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC taxi Delta lakehouse pipeline")
    parser.add_argument(
        "--months",
        default="2024-01,2024-02",
        help="Comma-separated YYYY-MM months to ingest (default: 2024-01,2024-02)",
    )
    parser.add_argument("--skip-quality", action="store_true", help="Skip the DQ gates")
    args = parser.parse_args()

    spark = build_spark()
    summary: dict = {"months": [], "silver": {}, "gold": {}, "quality": {}}
    t0 = time.time()
    try:
        for month in [m.strip() for m in args.months.split(",") if m.strip()]:
            parquet = os.path.join(
                os.path.abspath(DATA_DIR), f"yellow_tripdata_{month}.parquet"
            )
            summary["months"].append(stages.bronze_load(spark, parquet, month))
        summary["silver"] = stages.silver_upsert(spark)
        zones = os.path.join(os.path.abspath(DATA_DIR), "taxi_zone_lookup.csv")
        summary["gold"] = stages.gold_build(spark, zones)
        if not args.skip_quality:
            report = stages.quality_report(spark)
            summary["quality"] = report
            stages.write_report(
                report,
                os.path.join(os.path.dirname(__file__), "..", "..", "outputs", "quality_report.json"),
            )
    finally:
        spark.stop()
    summary["elapsed_seconds"] = round(time.time() - t0, 1)
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
