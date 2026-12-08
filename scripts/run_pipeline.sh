#!/usr/bin/env bash
# Run the whole pipeline end to end on your laptop: no Kafka or cloud needed.
#   ./scripts/run_pipeline.sh            # 150 drivers, 7 days
#   DRIVERS=500 DAYS=14 ./scripts/run_pipeline.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=src

DRIVERS="${DRIVERS:-150}"
DAYS="${DAYS:-7}"

echo "==> 1/6 Generating events ($DRIVERS drivers, $DAYS days)"
python -m telematics.producer --sink "${SOURCE:-file}" --drivers "$DRIVERS" --days "$DAYS"

echo "==> 2/6 Bronze: raw ingest"
python -m telematics.jobs.bronze_ingest

echo "==> 3/6 Silver: validate, dedupe, enrich"
python -m telematics.jobs.silver_transform
python -m telematics.jobs.quality_checks --layer silver

echo "==> 4/6 Gold: trips, driver risk scores, daily metrics"
python -m telematics.jobs.gold_aggregates
python -m telematics.jobs.quality_checks --layer gold

echo "==> 5/6 dbt: warehouse models + tests"
(cd dbt && dbt build --profiles-dir .)

echo "==> 6/6 Done. Quality reports: data/lake/_quality/  Warehouse: data/warehouse.duckdb"
