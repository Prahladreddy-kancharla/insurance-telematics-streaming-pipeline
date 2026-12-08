from collections import Counter

from telematics.producer import generate


def test_generator_is_deterministic():
    a = [e["event_id"] for e in generate(5, 1, seed=7)]
    b = [e["event_id"] for e in generate(5, 1, seed=7)]
    assert a == b


def test_generator_injects_duplicates_and_bad_records():
    events = list(generate(30, 2, seed=1))
    ids = Counter(e["event_id"] for e in events)
    dup_share = sum(c - 1 for c in ids.values()) / len(events)
    assert 0.005 < dup_share < 0.05

    bad = [
        e for e in events
        if e["driver_id"] is None
        or e["event_ts"] is None
        or not (0 <= e["speed_mph"] <= 160)
        or e["lat"] > 90
    ]
    assert 0 < len(bad) / len(events) < 0.02


def test_events_have_expected_fields():
    e = next(generate(1, 1, seed=3))
    assert set(e) >= {"event_id", "driver_id", "trip_id", "event_ts", "speed_mph", "accel_ms2"}
