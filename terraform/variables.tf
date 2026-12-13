variable "aws_region" {
  description = "AWS region where serverless ETL resources will be provisioned."
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Project prefix used for resource naming and tags."
  type        = string
  default     = "banco-caribe-etl"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)."
  type        = string
  default     = "dev"
}

variable "raw_bucket_name" {
  description = "Globally unique S3 bucket name for raw incoming transaction batches."
  type        = string
  default     = "banco-caribe-raw-transactions-dev"
}

variable "curated_bucket_name" {
  description = "Globally unique S3 bucket name for curated partitions and quarantine files."
  type        = string
  default     = "banco-caribe-curated-transactions-dev"
}

variable "dynamodb_table_name" {
  description = "DynamoDB table storing daily per-channel banking KPIs."
  type        = string
  default     = "banking_channel_kpis"
}
