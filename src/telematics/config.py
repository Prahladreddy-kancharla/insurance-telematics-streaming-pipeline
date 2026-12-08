"""Central configuration, driven by environment variables so the same code runs
locally (files + Parquet), on Docker (Kafka), and on Databricks (Delta + S3)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    lake_root: str = os.getenv("LAKE_ROOT", str(Path("data/lake").resolve()))
    landing_dir: str = os.getenv("LANDING_DIR", str(Path("data/landing").resolve()))
    table_format: str = os.getenv("TABLE_FORMAT", "parquet")  # "delta" on Databricks
    source: str = os.getenv("SOURCE", "file")  # "file" or "kafka"
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "telematics.events")
    watermark: str = os.getenv("WATERMARK", "10 minutes")

    def path(self, layer: str, table: str) -> str:
        return f"{self.lake_root}/{layer}/{table}"

    def checkpoint(self, name: str) -> str:
        return f"{self.lake_root}/_checkpoints/{name}"


settings = Settings()
