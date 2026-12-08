"""SparkSession factory. Adds Delta and Kafka packages only when they are needed."""

from __future__ import annotations

from pyspark.sql import SparkSession

from telematics.config import settings

DELTA_PKG = "io.delta:delta-spark_2.12:3.2.0"
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )

    packages = []
    if settings.table_format == "delta":
        packages.append(DELTA_PKG)
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    if settings.source == "kafka":
        packages.append(KAFKA_PKG)
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
