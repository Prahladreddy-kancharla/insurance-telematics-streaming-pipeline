# Insurance Telematics Streaming Pipeline

An end-to-end data pipeline for usage-based auto insurance. Phone telematics
events (GPS, speed, acceleration, phone use) stream through Kafka into a
bronze / silver / gold lakehouse built with Spark Structured Streaming, get
validated and deduplicated, and come out as trip summaries and a driver
risk score that pricing and underwriting teams can use. The gold layer is
loaded into Snowflake and modeled with dbt.

```mermaid
flowchart LR
    P[Telematics producer<br/>Python] -->|JSON events| K[(Kafka<br/>telematics.events)]
    K --> B[Bronze<br/>raw events + metadata]
    B --> S{Silver<br/>parse · validate · dedupe}
    S -->|valid| SE[silver.events]
    S -->|invalid| Q[silver.quarantine]
    SE --> QC1{{Quality gate}}
    QC1 --> G[Gold<br/>trip_summary · driver_scores · daily_metrics]
    G --> QC2{{Quality gate}}
    QC2 --> X[Parquet exports] --> SF[(Snowflake)]
    SF --> D[dbt models + tests]
    A[Airflow DAG] -.orchestrates.-> B & S & G & SF & D
    T[Terraform] -.provisions.-> S3[(S3 lake · Glue · IAM)]
```

## What it does

| Layer | Table | What's in it |
|---|---|---|
| Bronze | `bronze/events` | Every message exactly as received, plus ingest time and Kafka offset. Nothing dropped, so data can be replayed. |
| Silver | `silver/events` | Parsed, typed, validated and deduplicated events with behaviour flags (speeding, hard brake, hard acceleration, night driving). |
| Silver | `silver/quarantine` | Records that failed validation, with the reason, so nothing disappears silently. |
| Gold | `gold/trip_summary` | One row per trip: distance, duration, speeds, harsh events, phone-use and speeding time. |
| Gold | `gold/driver_scores` | One row per driver: per-100-mile event rates, time shares, a 0–100 risk score and a low / medium / high tier. |
| Gold | `gold/daily_metrics` | Fleet KPIs per day for monitoring. |
| dbt | `fct_driver_daily`, `mart_risk_tier_summary` | Warehouse models for analysts. |

## Results from a sample run

Run on 7 days of simulated data for 150 drivers (`./scripts/run_pipeline.sh`):

- **530,506** raw events ingested into bronze
- **10,120** duplicate device retries removed (1.9%)
- **2,579** malformed records quarantined (0.5%), split across missing driver ID,
  bad timestamp, impossible speed and bad coordinates
- **517,807** clean events in silver, rolled up into **1,689** trips
- All 12 Spark quality checks and 15 dbt tests passed
- End-to-end runtime on a laptop: about 1.5 minutes

Risk tiers produced (from `mart_risk_tier_summary`):

| Tier | Drivers | Share of miles | Hard brakes / 100 mi | Speeding time | Phone-use time |
|---|---|---|---|---|---|
| Low | 63 | 39% | 1.8 | 0.6% | 1.4% |
| Medium | 55 | 36% | 5.0 | 1.4% | 5.5% |
| High | 32 | 25% | 12.2 | 32.6% | 16.1% |

The simulator assigns each driver a hidden style (careful / average / risky).
The score recovers it well: all 31 risky drivers land in the high tier, and 63
of the 64 careful drivers land in the low tier.

## Design decisions

**Dirty data on purpose.** The producer injects duplicates (2%), late events
(1%) and malformed records (0.5%), because real device data has all three. A
pipeline tested only on clean data proves very little.

**Dedupe with a watermark.** `dropDuplicatesWithinWatermark` on a dedupe key
removes device retries across micro-batches while keeping streaming state
bounded. The key falls back to a hash of the raw message when `event_id` itself
is missing, so even broken records dedupe correctly before quarantine.

**Quarantine, don't drop.** Invalid records are written to their own table with
a reject reason. That makes data issues visible and countable, and a quality
gate fails the run if the quarantine rate goes above 5%.

**`availableNow` triggers.** The same streaming code runs continuously
(`--continuous`) or as an hourly Airflow task that processes whatever arrived
since the last checkpoint and stops. You keep exactly-once checkpointing and
dedupe state without paying for an always-on cluster.

**Quality gates between layers.** `quality_checks.py` checks row counts,
uniqueness, nulls, value ranges, quarantine rate, and the share of high-risk
drivers (a drift guard: if a bug pushes everyone into "high", the run stops
before the data reaches Snowflake).

**Explainable score.** Each behaviour metric is converted to a percentile
across the book of drivers, then combined with fixed weights (hard braking
30%, speeding 25%, phone use 25%, night driving 10%, hard acceleration 10%).
An underwriter can see exactly why a driver got their score. Drivers with
under 10 miles aren't scored, because their rates are too noisy.

**One codebase, three environments.** `TABLE_FORMAT` and `SOURCE` environment
variables switch between local files + Parquet, Kafka, and Delta Lake on
Databricks, without code changes.

## Project structure

```
src/telematics/
  producer.py              synthetic event generator (file or Kafka sink)
  transforms.py            pure Spark transformations (unit tested)
  config.py, spark.py      settings and SparkSession factory
  jobs/
    bronze_ingest.py       Kafka/files -> bronze (Structured Streaming)
    silver_transform.py    bronze -> silver + quarantine (Structured Streaming)
    gold_aggregates.py     silver -> gold tables + Parquet exports
    quality_checks.py      quality gate, writes a JSON report
dbt/                       staging + mart models, tests (DuckDB or Snowflake)
snowflake/load_gold.sql    stage + COPY INTO for the gold exports
airflow/dags/              hourly DAG with quality gates between layers
terraform/                 S3 lake, lifecycle tiering, Glue databases, IAM roles
tests/                     pytest unit tests for producer and transforms
docker-compose.yml         Kafka (KRaft) + Kafka UI
```

## How to run

Requirements: Python 3.10+, Java 17, and Docker (only for the Kafka mode).

```bash
pip install -r requirements.txt

# Whole pipeline on local files, no Kafka or cloud needed
./scripts/run_pipeline.sh
DRIVERS=500 DAYS=14 ./scripts/run_pipeline.sh   # bigger run

# Unit tests and lint
make test
make lint
```

Streaming through Kafka:

```bash
make kafka-up      # Kafka on localhost:9092, UI on http://localhost:8080
make stream        # produce events, run bronze and silver continuously
```

On Databricks with Delta Lake and S3:

```bash
export TABLE_FORMAT=delta SOURCE=kafka
export LAKE_ROOT=s3://<your-lake-bucket> KAFKA_BOOTSTRAP=<broker:9092>
```

Snowflake: provision the bucket and roles with Terraform, run
`snowflake/load_gold.sql`, then `dbt build --profiles-dir . --target snowflake`.

## What's been run and what hasn't

The local path (file source, Parquet, Spark jobs, quality checks, dbt on
DuckDB, unit tests) has been run end to end; the numbers above come from it.
The Kafka, Delta Lake, Snowflake, Airflow and Terraform pieces are written and
wired up but need their own infrastructure to run. CI runs `terraform
validate` on every push.

## Data

All data is synthetic, generated by `producer.py` with a fixed seed, so runs
are reproducible. No real driver data is used.
