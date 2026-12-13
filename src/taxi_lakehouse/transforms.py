"""Pure transforms: Bronze -> Silver -> Gold.

These functions take DataFrames and return DataFrames, so they are unit
testable without touching the lakehouse. Nothing here reads or writes disk.
"""
from pyspark.sql import DataFrame, functions as F

# Raw columns of the NYC TLC yellow-taxi parquet files.
RAW_COLS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]


def add_row_hash(df: DataFrame) -> DataFrame:
    """Deterministic hash of the whole raw row: the dedup / MERGE key.

    TLC files have no trip id, so identity is the content of the row.
    """
    return df.withColumn(
        "row_hash",
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in RAW_COLS]), 256),
    )


def clean_silver(df: DataFrame) -> DataFrame:
    """Bronze -> Silver: typing, invalid-row filters, fills, derived columns.

    Rules (all documented, all counted by the quality report):
    - drop rows with null pickup or dropoff timestamps
    - drop rows with trip_distance <= 0, fare_amount < 0 or total_amount < 0
    - drop rows where dropoff <= pickup (negative or zero duration)
    - passenger_count null -> 1 (documented assumption; counted)
    - payment_type null -> 5 (TLC code for Unknown)
    - dedup by row_hash (keep first occurrence)
    """
    cleaned = (
        df.filter(F.col("tpep_pickup_datetime").isNotNull())
        .filter(F.col("tpep_dropoff_datetime").isNotNull())
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("fare_amount") >= 0)
        .filter(F.col("total_amount") >= 0)
        .filter(F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
        .withColumn(
            "passenger_count",
            F.coalesce(F.col("passenger_count"), F.lit(1)).cast("int"),
        )
        .withColumn(
            "payment_type",
            F.coalesce(F.col("payment_type"), F.lit(5)).cast("int"),
        )
        .withColumn(
            "trip_duration_min",
            (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60.0,
        )
        .withColumn(
            "avg_speed_mph",
            F.when(
                F.col("trip_duration_min") > 0,
                F.col("trip_distance") / (F.col("trip_duration_min") / 60.0),
            ),
        )
        .withColumn(
            "tip_pct",
            F.when(F.col("fare_amount") > 0, F.col("tip_amount") / F.col("fare_amount")),
        )
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .dropDuplicates(["row_hash"])
    )
    return cleaned


def gold_daily_zone_revenue(silver: DataFrame, zones: DataFrame) -> DataFrame:
    """Gold: daily revenue by pickup zone (zone lookup joined in)."""
    return (
        silver.join(zones, silver["PULocationID"] == zones["LocationID"], "left")
        .groupBy("pickup_date", "PULocationID", "Zone", "Borough")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_pct"), 4).alias("avg_tip_pct"),
        )
        .orderBy("pickup_date", "PULocationID")
    )


def gold_hourly_demand(silver: DataFrame) -> DataFrame:
    """Gold: trips and average distance by pickup date and hour."""
    return (
        silver.groupBy("pickup_date", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_mi"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        )
        .orderBy("pickup_date", "pickup_hour")
    )


def gold_payment_mix(silver: DataFrame) -> DataFrame:
    """Gold: trip share and tip behaviour by payment type."""
    total = silver.count()
    return (
        silver.groupBy("payment_type")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.count("*") / F.lit(total), 4).alias("share"),
            F.round(F.avg("tip_pct"), 4).alias("avg_tip_pct"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
        .orderBy("payment_type")
    )


def gold_distance_bands(silver: DataFrame) -> DataFrame:
    """Gold: fare and speed by trip-distance band."""
    banded = silver.withColumn(
        "distance_band",
        F.when(F.col("trip_distance") < 1, "0-1 mi")
        .when(F.col("trip_distance") < 3, "1-3 mi")
        .when(F.col("trip_distance") < 5, "3-5 mi")
        .when(F.col("trip_distance") < 10, "5-10 mi")
        .otherwise("10+ mi"),
    )
    return (
        banded.groupBy("distance_band")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("avg_speed_mph"), 2).alias("avg_speed_mph"),
        )
        .orderBy("distance_band")
    )
