-- Load the gold Parquet exports from S3 into Snowflake.
-- Run once to set up, then COPY INTO is safe to re-run (Snowflake skips files
-- it has already loaded). Replace the bucket and storage integration names.

create database if not exists TELEMATICS;
create schema if not exists TELEMATICS.GOLD;
use schema TELEMATICS.GOLD;

create file format if not exists parquet_fmt type = parquet;

create stage if not exists gold_stage
  url = 's3://<your-lake-bucket>/exports/'
  storage_integration = <your_s3_integration>
  file_format = parquet_fmt;

-- Create tables from the Parquet schema so columns stay in sync with Spark.
create table if not exists trip_summary using template (
  select array_agg(object_construct(*)) from table(
    infer_schema(location => '@gold_stage/trip_summary.parquet', file_format => 'parquet_fmt')));

create table if not exists driver_scores using template (
  select array_agg(object_construct(*)) from table(
    infer_schema(location => '@gold_stage/driver_scores.parquet', file_format => 'parquet_fmt')));

create table if not exists daily_metrics using template (
  select array_agg(object_construct(*)) from table(
    infer_schema(location => '@gold_stage/daily_metrics.parquet', file_format => 'parquet_fmt')));

copy into trip_summary  from @gold_stage/trip_summary.parquet  match_by_column_name = case_insensitive;
copy into driver_scores from @gold_stage/driver_scores.parquet match_by_column_name = case_insensitive;
copy into daily_metrics from @gold_stage/daily_metrics.parquet match_by_column_name = case_insensitive;
