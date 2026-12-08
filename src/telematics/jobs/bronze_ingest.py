"""Bronze: land raw events exactly as received, plus ingestion metadata.

Nothing is parsed or dropped here. If a downstream rule is wrong, the raw data
is still available to replay.

    python -m telematics.jobs.bronze_ingest              # process what's there, then stop
    python -m telematics.jobs.bronze_ingest --continuous # keep running every 30s
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from telematics.config import settings
from telematics.spark import get_spark


def read_source(spark: SparkSession) -> DataFrame:
    if settings.source == "kafka":
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", settings.kafka_topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 200_000)
            .load()
            .select(
                F.col("value").cast("string").alias("value"),
                F.col("topic").alias("source_topic"),
                F.col("partition").alias("source_partition"),
                F.col("offset").alias("source_offset"),
            )
        )
    return (
        spark.readStream.format("text")
        .option("maxFilesPerTrigger", 10)
        .load(settings.landing_dir)
        .select(
            "value",
            F.lit("file").alias("source_topic"),
            F.lit(None).cast("int").alias("source_partition"),
            F.lit(None).cast("long").alias("source_offset"),
        )
    )


def run(continuous: bool = False) -> None:
    spark = get_spark("bronze_ingest")
    raw = read_source(spark).withColumn("ingest_ts", F.current_timestamp())
    raw = raw.withColumn("ingest_date", F.to_date("ingest_ts"))

    writer = (
        raw.writeStream.format(settings.table_format)
        .outputMode("append")
        .option("checkpointLocation", settings.checkpoint("bronze_events"))
        .partitionBy("ingest_date")
    )
    writer = (
        writer.trigger(processingTime="30 seconds")
        if continuous
        else writer.trigger(availableNow=True)
    )
    query = writer.start(settings.path("bronze", "events"))
    query.awaitTermination()
    print(f"bronze_ingest done: {query.lastProgress and query.lastProgress.get('numInputRows')} rows in last batch")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--continuous", action="store_true")
    run(ap.parse_args().continuous)
