"""Streaming ingestion demo (Structured Streaming -> Delta bronze_stream).

In production the source is a Kafka topic; locally the same code reads a
directory of JSON files as a stream, which is how the demo is exercised:
scripts/produce_stream_events.py drops JSON trip events into
data/stream_in/ in small batches and this query consumes them with
trigger(availableNow=True). Only the source format changes on Kafka:

    .format("kafka").option("kafka.bootstrap.servers", ...)
    .option("subscribe", "yellow-trips")
"""
import os

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from .spark import lakehouse_dir

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("VendorID", T.IntegerType()),
        T.StructField("tpep_pickup_datetime", T.StringType()),
        T.StructField("tpep_dropoff_datetime", T.StringType()),
        T.StructField("passenger_count", T.IntegerType()),
        T.StructField("trip_distance", T.DoubleType()),
        T.StructField("PULocationID", T.IntegerType()),
        T.StructField("DOLocationID", T.IntegerType()),
        T.StructField("payment_type", T.IntegerType()),
        T.StructField("fare_amount", T.DoubleType()),
        T.StructField("tip_amount", T.DoubleType()),
        T.StructField("total_amount", T.DoubleType()),
    ]
)


def stream_trip_events(spark: SparkSession, input_dir: str) -> DataFrame:
    """Run the streaming query once over all available files (availableNow)."""
    out_path = os.path.join(os.path.abspath(lakehouse_dir()), "bronze_stream")
    checkpoint = os.path.join(os.path.abspath(lakehouse_dir()), "_checkpoints", "bronze_stream")
    stream = (
        spark.readStream.schema(EVENT_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .json(input_dir)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn(
            "tpep_pickup_datetime", F.to_timestamp("tpep_pickup_datetime")
        )
        .withColumn(
            "tpep_dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime")
        )
    )
    query = (
        stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start(out_path)
    )
    query.awaitTermination()
    return spark.read.format("delta").load(out_path)
