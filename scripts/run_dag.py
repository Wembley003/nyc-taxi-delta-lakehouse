"""Local DAG runner: executes the Airflow DAG tasks in order, no Airflow needed.

Usage: python scripts/run_dag.py [--months 2024-01,2024-02]
Runs bronze -> silver -> gold -> quality, the same tasks and order as
dags/nyc_taxi_lakehouse.py.
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from taxi_lakehouse import pipeline_stages as stages
from taxi_lakehouse.spark import build_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--months", default="2024-01,2024-02")
    args = parser.parse_args()
    spark = build_spark("run-dag")
    try:
        for month in [m.strip() for m in args.months.split(",") if m.strip()]:
            print("bronze_load", stages.bronze_load(
                spark,
                os.path.join("data", "raw", f"yellow_tripdata_{month}.parquet"),
                month,
            ))
        print("silver_upsert", stages.silver_upsert(spark))
        print("gold_build", stages.gold_build(spark, os.path.join("data", "raw", "taxi_zone_lookup.csv")))
        report = stages.quality_report(spark)
        stages.write_report(report, os.path.join("outputs", "quality_report.json"))
        print("quality_gates", json.dumps(report, indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
