"""Synthetic telematics event producer.

Simulates drivers taking trips and emits one GPS/accelerometer ping every few
seconds. It deliberately injects the problems real device data has, so the
pipeline has something to handle:

* duplicate events (device retries)
* out-of-order / late events
* malformed records (missing IDs, impossible speeds, bad coordinates)

Usage:
    python -m telematics.producer --sink file  --drivers 200 --days 7
    python -m telematics.producer --sink kafka --drivers 50 --days 1
"""

from __future__ import annotations

import argparse
import json
import math
import random
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from telematics.config import settings

PING_INTERVAL_S = 5

# Driving-style profiles: (share of drivers, speeding tendency, harsh-braking
# probability per ping, chance per ping of picking up the phone, night-driving share)
PROFILES = {
    "careful": (0.45, -3.0, 0.001, 0.003, 0.05),
    "average": (0.40, 2.0, 0.003, 0.012, 0.12),
    "risky": (0.15, 9.0, 0.009, 0.04, 0.30),
}
PHONE_PUT_DOWN_P = 0.2  # phone sessions last ~25 seconds on average

ROAD_TYPES = [  # (speed limit mph, share of trip time)
    (25, 0.30),
    (35, 0.25),
    (45, 0.20),
    (65, 0.25),
]


@dataclass
class Driver:
    driver_id: str
    vehicle_id: str
    profile: str
    home_lat: float
    home_lon: float


def make_drivers(n: int, rng: random.Random) -> list[Driver]:
    names = list(PROFILES)
    weights = [PROFILES[p][0] for p in names]
    drivers = []
    for i in range(n):
        drivers.append(
            Driver(
                driver_id=f"D{i:05d}",
                vehicle_id=f"V{i:05d}",
                profile=rng.choices(names, weights)[0],
                # Spread around Columbus / Cincinnati, Ohio
                home_lat=rng.uniform(39.0, 40.1),
                home_lon=rng.uniform(-84.6, -82.8),
            )
        )
    return drivers


def trip_events(
    driver: Driver, start: datetime, rng: random.Random
) -> Iterator[dict]:
    _, speed_bias, brake_p, phone_p, _ = PROFILES[driver.profile]
    trip_id = f"T{uuid.UUID(int=rng.getrandbits(128)).hex[:12]}"
    duration_s = int(rng.uniform(6, 45) * 60)
    lat, lon = driver.home_lat, driver.home_lon
    heading = rng.uniform(0, 2 * math.pi)
    limit = rng.choices([r[0] for r in ROAD_TYPES], [r[1] for r in ROAD_TYPES])[0]
    speed = 0.0
    phone_active = False

    for t in range(0, duration_s, PING_INTERVAL_S):
        if rng.random() < 0.02:  # road change
            limit = rng.choices(
                [r[0] for r in ROAD_TYPES], [r[1] for r in ROAD_TYPES]
            )[0]
        target = max(0.0, rng.gauss(limit + speed_bias, 4))
        prev = speed
        speed = max(0.0, prev + (target - prev) * 0.35 + rng.gauss(0, 1.5))

        # Average acceleration over the interval (mph -> m/s^2). The phone's
        # accelerometer reports the peak, which is what harsh-event rules use.
        accel = (speed - prev) * 0.44704 / PING_INTERVAL_S
        if rng.random() < brake_p and prev > 15:
            speed = max(0.0, prev - rng.uniform(12, 22))  # harsh brake
            accel = -rng.uniform(3.1, 5.5)
        elif rng.random() < brake_p * 0.6 and prev < limit:
            speed = prev + rng.uniform(8, 14)  # aggressive acceleration
            accel = rng.uniform(3.1, 4.5)

        if phone_active:
            phone_active = rng.random() > PHONE_PUT_DOWN_P
        else:
            phone_active = rng.random() < phone_p

        dist_deg = speed * PING_INTERVAL_S / 3600 / 69.0
        heading += rng.gauss(0, 0.15)
        lat += dist_deg * math.cos(heading)
        lon += dist_deg * math.sin(heading)

        yield {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "driver_id": driver.driver_id,
            "vehicle_id": driver.vehicle_id,
            "trip_id": trip_id,
            "event_ts": (start + timedelta(seconds=t)).isoformat(),
            "ping_interval_s": PING_INTERVAL_S,
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "speed_mph": round(speed, 2),
            "speed_limit_mph": limit,
            "accel_ms2": round(accel, 3),
            "phone_in_use": phone_active,
            "device_os": rng.choice(["ios", "android"]),
        }


def corrupt(event: dict, rng: random.Random) -> dict:
    bad = dict(event)
    kind = rng.choice(["no_driver", "bad_speed", "bad_coords", "no_ts"])
    if kind == "no_driver":
        bad["driver_id"] = None
    elif kind == "bad_speed":
        bad["speed_mph"] = rng.choice([-12.0, 412.5])
    elif kind == "bad_coords":
        bad["lat"] = 999.0
    else:
        bad["event_ts"] = None
    return bad


def generate(
    n_drivers: int,
    days: int,
    seed: int = 42,
    dup_rate: float = 0.02,
    bad_rate: float = 0.005,
    late_rate: float = 0.01,
    end: datetime | None = None,
) -> Iterator[dict]:
    """Yield events in (roughly) arrival order, with dirty data mixed in."""
    rng = random.Random(seed)
    drivers = make_drivers(n_drivers, rng)
    end = end or datetime(2026, 11, 30, tzinfo=timezone.utc)
    start_day = end - timedelta(days=days)
    late_buffer: list[dict] = []

    for d in range(days):
        day = start_day + timedelta(days=d)
        day_events: list[tuple[datetime, dict]] = []
        for drv in drivers:
            night_share = PROFILES[drv.profile][4]
            for _ in range(rng.choice([0, 1, 2, 2, 3])):
                if rng.random() < night_share:
                    hour = rng.choice([22, 23, 0, 1, 2, 3])
                else:
                    hour = rng.randint(6, 21)
                start = day + timedelta(hours=hour, minutes=rng.randint(0, 59))
                for ev in trip_events(drv, start, rng):
                    day_events.append((start, ev))
        day_events.sort(key=lambda x: x[1]["event_ts"])

        for _, ev in day_events:
            if rng.random() < late_rate:
                late_buffer.append(ev)  # arrives later than it happened
                continue
            out = corrupt(ev, rng) if rng.random() < bad_rate else ev
            yield out
            if rng.random() < dup_rate:
                yield dict(out)  # device retry -> exact duplicate
            if late_buffer and rng.random() < 0.05:
                yield late_buffer.pop(0)
    yield from late_buffer


def write_files(events: Iterator[dict], out_dir: Path, batch_size: int) -> int:
    out_dir.mkdir(parents=True, exist_ok=True)
    batch, n, file_no = [], 0, 0
    for ev in events:
        batch.append(json.dumps(ev))
        n += 1
        if len(batch) >= batch_size:
            (out_dir / f"events_{file_no:05d}.json").write_text("\n".join(batch) + "\n")
            batch, file_no = [], file_no + 1
    if batch:
        (out_dir / f"events_{file_no:05d}.json").write_text("\n".join(batch) + "\n")
    return n


def write_kafka(events: Iterator[dict], bootstrap: str, topic: str) -> int:
    from confluent_kafka import Producer  # imported lazily: optional dependency

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50})
    n = 0
    for ev in events:
        key = (ev.get("driver_id") or "unknown").encode()
        producer.produce(topic, key=key, value=json.dumps(ev).encode())
        n += 1
        if n % 10_000 == 0:
            producer.poll(0)
    producer.flush()
    return n


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sink", choices=["file", "kafka"], default="file")
    p.add_argument("--drivers", type=int, default=200)
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--batch-size", type=int, default=20_000)
    args = p.parse_args()

    events = generate(args.drivers, args.days, seed=args.seed)
    if args.sink == "file":
        n = write_files(events, Path(settings.landing_dir), args.batch_size)
        print(f"Wrote {n:,} events to {settings.landing_dir}")
    else:
        n = write_kafka(events, settings.kafka_bootstrap, settings.kafka_topic)
        print(f"Produced {n:,} events to Kafka topic {settings.kafka_topic}")


if __name__ == "__main__":
    main()
