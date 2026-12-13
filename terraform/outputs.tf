output "raw_bucket_name" {
  description = "Name of the S3 raw landing bucket."
  value       = aws_s3_bucket.raw.bucket
}

output "curated_bucket_name" {
  description = "Name of the S3 curated and quarantine bucket."
  value       = aws_s3_bucket.curated.bucket
}

output "dynamodb_table_name" {
  description = "Name of the DynamoDB daily channel KPIs table."
  value       = aws_dynamodb_table.channel_kpis.name
}

output "ingest_lambda_arn" {
  description = "ARN of the transaction ingestion Lambda function."
  value       = aws_lambda_function.ingest_transactions.arn
}

output "query_lambda_arn" {
  description = "ARN of the KPI query API Lambda function."
  value       = aws_lambda_function.query_kpis.arn
}
