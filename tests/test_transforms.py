import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from telematics.transforms import (
    SILVER_COLUMNS,
    add_validation,
    build_driver_scores,
    build_trip_summary,
    enrich,
    parse_events,
)


def event(**overrides):
    base = {
        "event_id": "e1",
        "driver_id": "D1",
        "vehicle_id": "V1",
        "trip_id": "T1",
        "event_ts": "2026-11-20T08:00:00+00:00",
        "ping_interval_s": 5,
        "lat": 39.1,
        "lon": -84.5,
        "speed_mph": 40.0,
        "speed_limit_mph": 35,
        "accel_ms2": 0.2,
        "phone_in_use": False,
        "device_os": "ios",
    }
    base.update(overrides)
    return base


def raw_df(spark, events):
    rows = [(json.dumps(e), datetime(2026, 11, 20, tzinfo=timezone.utc)) for e in events]
    return spark.createDataFrame(rows, "value string, ingest_ts timestamp")


def test_validation_flags_each_bad_record(spark):
    events = [
        event(event_id="ok"),
        event(event_id="a", driver_id=None),
        event(event_id="b", speed_mph=400.0),
        event(event_id="c", lat=999.0),
        event(event_id="d", event_ts="not-a-date"),
    ]
    out = add_validation(parse_events(raw_df(spark, events)))
    reasons = {r.event_id: r.reject_reason for r in out.collect()}
    assert reasons == {
        "ok": None,
        "a": "missing_driver_id",
        "b": "speed_out_of_range",
        "c": "coordinates_out_of_range",
        "d": "missing_or_bad_timestamp",
    }


def test_malformed_json_gets_a_dedup_key(spark):
    df = spark.createDataFrame(
        [("{not json", datetime(2026, 11, 20, tzinfo=timezone.utc))],
        "value string, ingest_ts timestamp",
    )
    row = add_validation(parse_events(df)).first()
    assert row.dedup_key is not None
    assert row.reject_reason == "missing_event_id"


def test_enrich_flags(spark):
    events = [
        event(event_id="speeding", speed_mph=50.0, speed_limit_mph=35),
        event(event_id="brake", accel_ms2=-4.0),
        event(event_id="night", event_ts="2026-11-20T02:00:00+00:00"),
    ]
    df = enrich(add_validation(parse_events(raw_df(spark, events)))).select(*SILVER_COLUMNS)
    rows = {r.event_id: r for r in df.collect()}
    assert rows["speeding"].is_speeding
    assert rows["brake"].is_hard_brake and not rows["brake"].is_speeding
    assert rows["night"].is_night
    assert abs(rows["speeding"].distance_miles - 50 * 5 / 3600) < 1e-9


def _silver(spark, events):
    return enrich(add_validation(parse_events(raw_df(spark, events)))).select(*SILVER_COLUMNS)


def test_trip_summary_aggregates(spark):
    events = [
        event(event_id=f"e{i}", event_ts=f"2026-11-20T08:00:{i * 5:02d}+00:00",
              speed_mph=36.0, accel_ms2=-4.0 if i == 2 else 0.0, phone_in_use=i < 2)
        for i in range(4)
    ]
    trip = build_trip_summary(_silver(spark, events)).first()
    assert trip.ping_count == 4
    assert trip.hard_brakes == 1
    assert trip.phone_use_seconds == 10
    assert trip.driving_seconds == 20
    assert trip.duration_min > 0
    assert abs(trip.distance_miles - 0.2) < 1e-3  # 36 mph for 20 seconds


def test_driver_scores_rank_risky_driver_higher(spark):
    events = []
    # (speed, pings between hard brakes, uses phone)
    for d, (speed, brake_every, phone) in {
        "SAFE": (30.0, 10_000, False),
        "MID": (45.0, 100, False),
        "RISKY": (60.0, 50, True),
    }.items():
        for i in range(400):  # ~ 33 minutes of driving each
            events.append(event(
                event_id=f"{d}{i}", driver_id=d, trip_id=f"T{d}",
                event_ts=f"2026-11-20T{8 + i // 720:02d}:{(i * 5 // 60) % 60:02d}:{i * 5 % 60:02d}+00:00",
                speed_mph=speed, accel_ms2=-4.0 if i % brake_every == 0 else 0.0,
                phone_in_use=phone and i % 3 == 0, speed_limit_mph=35,
            ))
    trips = build_trip_summary(_silver(spark, events))
    scores = {r.driver_id: r.risk_score for r in build_driver_scores(trips, min_miles=1).collect()}
    assert scores["RISKY"] > scores["MID"] > scores["SAFE"]
    assert all(0 <= s <= 100 for s in scores.values())


def test_low_mileage_drivers_are_not_scored(spark):
    events = [event(event_id=f"e{i}", event_ts=f"2026-11-20T08:00:{i * 5:02d}+00:00") for i in range(3)]
    trips = build_trip_summary(_silver(spark, events))
    assert build_driver_scores(trips, min_miles=10).count() == 0


def test_silver_has_no_rejected_columns(spark):
    df = _silver(spark, [event()])
    assert "reject_reason" not in df.columns
    assert df.filter(F.col("event_date").isNull()).count() == 0
