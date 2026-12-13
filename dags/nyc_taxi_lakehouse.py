"""Airflow DAG: daily NYC taxi lakehouse (Bronze -> Silver -> Gold -> DQ).

Deploy: copy this file to your Airflow dags/ folder. The tasks call the
same functions the CLI runs (src/taxi_lakehouse), so the DAG and the
local run can never drift apart. Local run without Airflow:
`python scripts/run_dag.py` executes the same tasks in dependency order.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from taxi_lakehouse import pipeline_stages as stages
from taxi_lakehouse.spark import build_spark

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _bronze(**_):
    spark = build_spark("dag-bronze")
    try:
        for month in ("2024-01", "2024-02"):
            stages.bronze_load(
                spark, f"data/raw/yellow_tripdata_{month}.parquet", month
            )
    finally:
        spark.stop()


def _silver(**_):
    spark = build_spark("dag-silver")
    try:
        stages.silver_upsert(spark)
    finally:
        spark.stop()


def _gold(**_):
    spark = build_spark("dag-gold")
    try:
        stages.gold_build(spark, "data/raw/taxi_zone_lookup.csv")
    finally:
        spark.stop()


def _quality(**_):
    spark = build_spark("dag-quality")
    try:
        report = stages.quality_report(spark)
        stages.write_report(report, "outputs/quality_report.json")
    finally:
        spark.stop()


with DAG(
    dag_id="nyc_taxi_delta_lakehouse",
    default_args=DEFAULT_ARGS,
    description="NYC yellow taxi: Bronze -> Silver -> Gold on Delta Lake",
    schedule_interval="@daily",
    start_date=datetime(2024, 3, 1),
    catchup=False,
    tags=["delta-lake", "pyspark", "nyc-taxi"],
) as dag:
    bronze = PythonOperator(task_id="bronze_load", python_callable=_bronze)
    silver = PythonOperator(task_id="silver_upsert", python_callable=_silver)
    gold = PythonOperator(task_id="gold_build", python_callable=_gold)
    quality = PythonOperator(task_id="quality_gates", python_callable=_quality)

    bronze >> silver >> gold >> quality
