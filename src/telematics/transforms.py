"""Pure DataFrame transformations, kept separate from I/O so they are unit-testable."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("driver_id", T.StringType()),
        T.StructField("vehicle_id", T.StringType()),
        T.StructField("trip_id", T.StringType()),
        T.StructField("event_ts", T.StringType()),
        T.StructField("ping_interval_s", T.IntegerType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("speed_mph", T.DoubleType()),
        T.StructField("speed_limit_mph", T.IntegerType()),
        T.StructField("accel_ms2", T.DoubleType()),
        T.StructField("phone_in_use", T.BooleanType()),
        T.StructField("device_os", T.StringType()),
    ]
)

HARD_BRAKE_MS2 = -3.0  # ~0.3 g deceleration
HARD_ACCEL_MS2 = 3.0
SPEEDING_MARGIN_MPH = 10
NIGHT_HOURS = (0, 1, 2, 3, 4, 22, 23)


# ---------------------------------------------------------------- bronze -> silver
def parse_events(raw: DataFrame) -> DataFrame:
    """Parse raw JSON strings from bronze. Keeps the raw value for quarantine."""
    parsed = raw.withColumn("e", F.from_json("value", EVENT_SCHEMA))
    return parsed.select(
        "value",
        "ingest_ts",
        "e.*",
        F.to_timestamp("e.event_ts").alias("event_time"),
        # A dedupe key that still works when event_id itself is missing
        F.coalesce(F.col("e.event_id"), F.sha2("value", 256)).alias("dedup_key"),
    ).drop("event_ts")


def add_validation(df: DataFrame) -> DataFrame:
    """Attach a reject_reason (null = valid). First failing rule wins."""
    reason = (
        F.when(F.col("event_id").isNull(), "missing_event_id")
        .when(F.col("driver_id").isNull(), "missing_driver_id")
        .when(F.col("trip_id").isNull(), "missing_trip_id")
        .when(F.col("event_time").isNull(), "missing_or_bad_timestamp")
        .when(
            F.col("speed_mph").isNull() | ~F.col("speed_mph").between(0, 160),
            "speed_out_of_range",
        )
        .when(
            ~F.col("lat").between(-90, 90) | ~F.col("lon").between(-180, 180),
            "coordinates_out_of_range",
        )
    )
    return df.withColumn("reject_reason", reason)


def enrich(df: DataFrame) -> DataFrame:
    """Derive driving-behaviour flags used by underwriting/risk scoring."""
    interval = F.coalesce(F.col("ping_interval_s"), F.lit(5))
    return (
        df.withColumn("event_date", F.to_date("event_time"))
        .withColumn("distance_miles", F.col("speed_mph") * interval / 3600.0)
        .withColumn(
            "is_speeding",
            F.col("speed_mph") > F.col("speed_limit_mph") + SPEEDING_MARGIN_MPH,
        )
        .withColumn("is_hard_brake", F.col("accel_ms2") <= HARD_BRAKE_MS2)
        .withColumn("is_hard_accel", F.col("accel_ms2") >= HARD_ACCEL_MS2)
        .withColumn("is_night", F.hour("event_time").isin(*NIGHT_HOURS))
        .withColumn("interval_s", interval)
    )


SILVER_COLUMNS = [
    "event_id",
    "driver_id",
    "vehicle_id",
    "trip_id",
    "event_time",
    "event_date",
    "lat",
    "lon",
    "speed_mph",
    "speed_limit_mph",
    "accel_ms2",
    "phone_in_use",
    "device_os",
    "interval_s",
    "distance_miles",
    "is_speeding",
    "is_hard_brake",
    "is_hard_accel",
    "is_night",
    "ingest_ts",
]


# ---------------------------------------------------------------- silver -> gold
def build_trip_summary(silver: DataFrame) -> DataFrame:
    """One row per trip."""
    secs = F.col("interval_s")
    return (
        silver.groupBy("trip_id", "driver_id", "vehicle_id")
        .agg(
            F.min("event_time").alias("trip_start"),
            F.max("event_time").alias("trip_end"),
            F.count("*").alias("ping_count"),
            F.round(F.sum("distance_miles"), 3).alias("distance_miles"),
            F.round(F.max("speed_mph"), 1).alias("max_speed_mph"),
            F.round(F.avg("speed_mph"), 1).alias("avg_speed_mph"),
            F.sum(F.col("is_hard_brake").cast("int")).alias("hard_brakes"),
            F.sum(F.col("is_hard_accel").cast("int")).alias("hard_accels"),
            F.sum(F.when(F.col("is_speeding"), secs).otherwise(0)).alias(
                "speeding_seconds"
            ),
            F.sum(F.when(F.col("phone_in_use"), secs).otherwise(0)).alias(
                "phone_use_seconds"
            ),
            F.sum(F.when(F.col("is_night"), secs).otherwise(0)).alias("night_seconds"),
            F.sum(secs).alias("driving_seconds"),
        )
        .withColumn("trip_date", F.to_date("trip_start"))
        .withColumn(
            "duration_min",
            F.round(
                (F.unix_timestamp("trip_end") - F.unix_timestamp("trip_start")) / 60.0
                + F.lit(5 / 60.0),
                2,
            ),
        )
    )


# Weights for the composite risk score (sum to 1). Kept transparent on purpose:
# an underwriter should be able to explain why a driver got their score.
SCORE_WEIGHTS = {
    "hard_brakes_per_100mi": 0.30,
    "speeding_pct": 0.25,
    "phone_use_pct": 0.25,
    "night_pct": 0.10,
    "hard_accels_per_100mi": 0.10,
}


def build_driver_scores(trips: DataFrame, min_miles: float = 10.0) -> DataFrame:
    """Aggregate trips into driver-level behaviour metrics and a 0-100 risk score.

    Each metric is converted to a percentile rank across the book of drivers,
    then combined with SCORE_WEIGHTS. Higher score = riskier driving.
    """
    drivers = (
        trips.groupBy("driver_id")
        .agg(
            F.countDistinct("trip_id").alias("trips"),
            F.min("trip_date").alias("first_trip_date"),
            F.max("trip_date").alias("last_trip_date"),
            F.sum("distance_miles").alias("miles"),
            F.sum("driving_seconds").alias("driving_seconds"),
            F.sum("hard_brakes").alias("hard_brakes"),
            F.sum("hard_accels").alias("hard_accels"),
            F.sum("speeding_seconds").alias("speeding_seconds"),
            F.sum("phone_use_seconds").alias("phone_use_seconds"),
            F.sum("night_seconds").alias("night_seconds"),
        )
        .withColumn("enough_data", F.col("miles") >= min_miles)
        .withColumn(
            "hard_brakes_per_100mi", F.col("hard_brakes") / F.col("miles") * 100
        )
        .withColumn(
            "hard_accels_per_100mi", F.col("hard_accels") / F.col("miles") * 100
        )
        .withColumn(
            "speeding_pct", F.col("speeding_seconds") / F.col("driving_seconds") * 100
        )
        .withColumn(
            "phone_use_pct", F.col("phone_use_seconds") / F.col("driving_seconds") * 100
        )
        .withColumn("night_pct", F.col("night_seconds") / F.col("driving_seconds") * 100)
    )

    scored = drivers.filter("enough_data")
    w = Window.orderBy  # percent_rank needs an ordered window over all drivers
    score = F.lit(0.0)
    for metric, weight in SCORE_WEIGHTS.items():
        scored = scored.withColumn(f"{metric}_pctl", F.percent_rank().over(w(metric)))
        score = score + F.col(f"{metric}_pctl") * weight

    scored = scored.withColumn("risk_score", F.round(score * 100, 1)).withColumn(
        "risk_tier",
        F.when(F.col("risk_score") >= 70, "high")
        .when(F.col("risk_score") >= 40, "medium")
        .otherwise("low"),
    )

    keep = [
        "driver_id",
        "trips",
        "first_trip_date",
        "last_trip_date",
        F.round("miles", 1).alias("miles"),
        F.round("hard_brakes_per_100mi", 2).alias("hard_brakes_per_100mi"),
        F.round("hard_accels_per_100mi", 2).alias("hard_accels_per_100mi"),
        F.round("speeding_pct", 2).alias("speeding_pct"),
        F.round("phone_use_pct", 2).alias("phone_use_pct"),
        F.round("night_pct", 2).alias("night_pct"),
        "risk_score",
        "risk_tier",
    ]
    return scored.select(*keep)


def build_daily_metrics(trips: DataFrame) -> DataFrame:
    """Fleet-level daily KPIs for monitoring."""
    return (
        trips.groupBy("trip_date")
        .agg(
            F.countDistinct("driver_id").alias("active_drivers"),
            F.count("*").alias("trips"),
            F.round(F.sum("distance_miles"), 1).alias("miles"),
            F.sum("hard_brakes").alias("hard_brakes"),
            F.round(F.sum("speeding_seconds") / F.sum("driving_seconds") * 100, 2).alias(
                "speeding_pct"
            ),
        )
        .withColumn(
            "hard_brakes_per_100mi", F.round(F.col("hard_brakes") / F.col("miles") * 100, 2)
        )
        .orderBy("trip_date")
    )
