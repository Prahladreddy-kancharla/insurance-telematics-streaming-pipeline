"""Data quality gate. Runs after silver and gold; exits non-zero on any failure
so the orchestrator stops before bad data reaches consumers.

    python -m telematics.jobs.quality_checks --layer silver
    python -m telematics.jobs.quality_checks --layer gold
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from telematics.config import settings
from telematics.spark import get_spark


@dataclass
class CheckResult:
    table: str
    check: str
    passed: bool
    observed: float
    threshold: str


def _load(spark: SparkSession, layer: str, table: str) -> DataFrame:
    return spark.read.format(settings.table_format).load(settings.path(layer, table))


def check_silver(spark: SparkSession) -> list[CheckResult]:
    silver = _load(spark, "silver", "events")
    total = silver.count()
    try:
        quarantined = _load(spark, "silver", "quarantine").count()
    except Exception:  # no bad records yet
        quarantined = 0

    dupes = total - silver.select("event_id").distinct().count()
    nulls = silver.select(
        *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ("driver_id", "trip_id", "event_time")]
    ).first().asDict()
    bad_speed = silver.filter(~F.col("speed_mph").between(0, 160)).count()
    quarantine_rate = quarantined / max(total + quarantined, 1) * 100

    return [
        CheckResult("silver.events", "row_count_positive", total > 0, total, "> 0"),
        CheckResult("silver.events", "no_duplicate_event_id", dupes == 0, dupes, "== 0"),
        *[
            CheckResult("silver.events", f"not_null_{c}", v == 0, v, "== 0")
            for c, v in nulls.items()
        ],
        CheckResult("silver.events", "speed_in_range", bad_speed == 0, bad_speed, "== 0"),
        CheckResult(
            "silver.quarantine",
            "quarantine_rate_pct",
            quarantine_rate < 5,
            round(quarantine_rate, 3),
            "< 5%",
        ),
    ]


def check_gold(spark: SparkSession) -> list[CheckResult]:
    trips = _load(spark, "gold", "trip_summary")
    drivers = _load(spark, "gold", "driver_scores")

    bad_duration = trips.filter(F.col("duration_min") <= 0).count()
    dup_trips = trips.count() - trips.select("trip_id").distinct().count()
    bad_score = drivers.filter(~F.col("risk_score").between(0, 100)).count()
    tiers = {r["risk_tier"] for r in drivers.select("risk_tier").distinct().collect()}
    high_share = (
        drivers.filter(F.col("risk_tier") == "high").count() / max(drivers.count(), 1) * 100
    )

    return [
        CheckResult("gold.trip_summary", "unique_trip_id", dup_trips == 0, dup_trips, "== 0"),
        CheckResult("gold.trip_summary", "positive_duration", bad_duration == 0, bad_duration, "== 0"),
        CheckResult("gold.driver_scores", "score_between_0_100", bad_score == 0, bad_score, "== 0"),
        CheckResult(
            "gold.driver_scores",
            "valid_tiers",
            tiers <= {"low", "medium", "high"},
            len(tiers),
            "subset of low/medium/high",
        ),
        # Distribution drift guard: if a bug makes everyone "high risk" we want to know.
        CheckResult(
            "gold.driver_scores",
            "high_tier_share_pct",
            5 <= high_share <= 40,
            round(high_share, 2),
            "between 5% and 40%",
        ),
    ]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--layer", choices=["silver", "gold"], required=True)
    layer = ap.parse_args().layer

    spark = get_spark(f"quality_{layer}")
    results = check_silver(spark) if layer == "silver" else check_gold(spark)

    report_dir = Path(settings.lake_root) / "_quality"
    report_dir.mkdir(parents=True, exist_ok=True)
    report = {
        "layer": layer,
        "run_at": datetime.now(timezone.utc).isoformat(),
        "results": [asdict(r) for r in results],
    }
    (report_dir / f"{layer}_report.json").write_text(json.dumps(report, indent=2))

    for r in results:
        status = "PASS" if r.passed else "FAIL"
        print(f"[{status}] {r.table:<22} {r.check:<26} observed={r.observed} ({r.threshold})")

    if not all(r.passed for r in results):
        sys.exit(1)


if __name__ == "__main__":
    main()
