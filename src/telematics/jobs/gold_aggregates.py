"""Gold: business-level tables for pricing, underwriting and monitoring.

    python -m telematics.jobs.gold_aggregates

Writes:
  gold/trip_summary    one row per trip
  gold/driver_scores   one row per driver with a 0-100 risk score and tier
  gold/daily_metrics   fleet KPIs per day
  exports/*.parquet    flat copies for loading into Snowflake / dbt
"""

from __future__ import annotations

from pathlib import Path

from telematics.config import settings
from telematics.spark import get_spark
from telematics.transforms import (
    build_daily_metrics,
    build_driver_scores,
    build_trip_summary,
)


def run() -> None:
    spark = get_spark("gold_aggregates")
    silver = spark.read.format(settings.table_format).load(
        settings.path("silver", "events")
    )

    trips = build_trip_summary(silver).cache()
    drivers = build_driver_scores(trips)
    daily = build_daily_metrics(trips)

    outputs = {
        "trip_summary": (trips, ["trip_date"]),
        "driver_scores": (drivers, []),
        "daily_metrics": (daily, []),
    }
    export_dir = Path(settings.lake_root) / "exports"
    export_dir.mkdir(parents=True, exist_ok=True)

    for name, (df, parts) in outputs.items():
        w = df.write.format(settings.table_format).mode("overwrite")
        if parts:
            w = w.partitionBy(*parts)
        w.save(settings.path("gold", name))
        # Single-file export: what a Snowflake COPY INTO or dbt-duckdb reads.
        df.toPandas().to_parquet(export_dir / f"{name}.parquet", index=False)
        print(f"gold.{name}: {df.count():,} rows")


if __name__ == "__main__":
    run()
