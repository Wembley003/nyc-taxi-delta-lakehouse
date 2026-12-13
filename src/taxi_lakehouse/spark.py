"""Spark session factory with Delta Lake enabled (local mode).

On Databricks this file disappears: the cluster already ships Delta Lake.
Locally we configure the same Delta extensions so the code runs unchanged.

The Delta jars (delta-spark_2.12-3.2.1.jar, delta-storage-3.2.1.jar,
downloaded once from Maven Central, kept in ./jars) are copied into the
PySpark installation's jars/ directory at setup time, so they are on the
gateway JVM classpath at launch. That replaces
configure_spark_with_delta_pip, which resolves them from Maven on every
start and fails on flaky networks (and spark.jars, whose RPC distribution
fails in this sandbox).
"""
import os

from pyspark.sql import SparkSession

# The persistent Temurin JDK 17 lives in the workspace (apt's JDK is wiped
# on VM replacement). Prefer it when JAVA_HOME is not already set.
if "JAVA_HOME" not in os.environ:
    for _cand in (
        os.path.expanduser("~/workspace/jdk17"),
        "/usr/lib/jvm/default-java",
    ):
        if os.path.exists(os.path.join(_cand, "bin", "java")):
            os.environ["JAVA_HOME"] = _cand
            break


def lakehouse_dir() -> str:
    """Root directory of the local lakehouse (Delta tables live here)."""
    return os.environ.get(
        "TAXI_LAKEHOUSE_DIR",
        os.path.join(os.path.dirname(__file__), "..", "..", "lakehouse"),
    )


def build_spark(app_name: str = "nyc-taxi-delta-lakehouse") -> SparkSession:
    """Build a local Spark session with the Delta Lake extensions."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        # Bind to loopback: in this sandbox Spark otherwise picks the
        # container's CGNAT address and driver/executor RPC breaks
        # ("Broken pipe") on write jobs.
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        # Shuffle / spill goes to the workspace, not /tmp (512 MB tmpfs):
        # the silver dedup shuffle alone exceeds it on 5.8 M rows.
        .config(
            "spark.local.dir",
            os.environ.get(
                "SPARK_LOCAL_DIR",
                os.path.join(os.path.expanduser("~"), "workspace", "tmpbuild", "spark-tmp"),
            ),
        )
        .config("spark.sql.warehouse.dir", os.path.abspath(lakehouse_dir()))
    )
    return builder.getOrCreate()
