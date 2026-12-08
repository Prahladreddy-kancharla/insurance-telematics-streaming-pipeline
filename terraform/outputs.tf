output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "pipeline_role_arn" {
  value = aws_iam_role.pipeline.arn
}

output "snowflake_role_arn" {
  value = aws_iam_role.snowflake.arn
}

output "glue_databases" {
  value = [for db in aws_glue_catalog_database.layers : db.name]
}
