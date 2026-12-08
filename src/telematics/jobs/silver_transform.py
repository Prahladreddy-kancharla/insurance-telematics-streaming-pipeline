"""Silver: parse, validate, deduplicate and enrich events.

* Bad records go to a quarantine table with a reason instead of being dropped.
* Duplicates (device retries) are removed with a watermark, so state does not
  grow forever and late events within the watermark are still handled.

    python -m telematics.jobs.silver_transform
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from telematics.config import settings
from telematics.spark import get_spark
from telematics.transforms import SILVER_COLUMNS, add_validation, enrich, parse_events


def write_batch(batch: DataFrame, batch_id: int) -> None:
    batch.persist()
    valid = batch.filter(F.col("reject_reason").isNull())
    invalid = batch.filter(F.col("reject_reason").isNotNull())

    (
        enrich(valid)
        .select(*SILVER_COLUMNS)
        .write.format(settings.table_format)
        .mode("append")
        .partitionBy("event_date")
        .save(settings.path("silver", "events"))
    )
    (
        invalid.select(
            "value",
            "reject_reason",
            "ingest_ts",
            F.lit(batch_id).alias("batch_id"),
            F.current_timestamp().alias("quarantined_at"),
        )
        .write.format(settings.table_format)
        .mode("append")
        .save(settings.path("silver", "quarantine"))
    )
    batch.unpersist()


def run(continuous: bool = False) -> None:
    spark = get_spark("silver_transform")
    bronze = spark.readStream.format(settings.table_format)
    if settings.table_format == "parquet":
        # The file source needs the schema up front.
        bronze = bronze.schema(
            spark.read.parquet(settings.path("bronze", "events")).schema
        )
    bronze = bronze.load(settings.path("bronze", "events"))

    parsed = add_validation(parse_events(bronze))

    # Watermark on ingest time (always present) so even records with a bad
    # event timestamp flow through dedupe and reach quarantine.
    deduped = parsed.withWatermark("ingest_ts", settings.watermark).dropDuplicatesWithinWatermark(
        ["dedup_key"]
    )

    writer = (
        deduped.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", settings.checkpoint("silver_events"))
    )
    writer = (
        writer.trigger(processingTime="30 seconds")
        if continuous
        else writer.trigger(availableNow=True)
    )
    writer.start().awaitTermination()
    print("silver_transform done")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--continuous", action="store_true")
    run(ap.parse_args().continuous)
