terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "Terraform"
      Owner       = "Orlando Mo Chen"
    }
  }
}

# ------------------------------------------------------------------------------
# 1. Amazon S3 Buckets (Raw Landing + Curated/Quarantine) with SSE-S3 & Block Public Access
# ------------------------------------------------------------------------------

resource "aws_s3_bucket" "raw" {
  bucket = var.raw_bucket_name
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket" "curated" {
  bucket = var.curated_bucket_name
}

resource "aws_s3_bucket_server_side_encryption_configuration" "curated" {
  bucket = aws_s3_bucket.curated.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "curated" {
  bucket                  = aws_s3_bucket.curated.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ------------------------------------------------------------------------------
# 2. Amazon DynamoDB Table (On-Demand PAY_PER_REQUEST)
# ------------------------------------------------------------------------------

resource "aws_dynamodb_table" "channel_kpis" {
  name         = var.dynamodb_table_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "channel"
  range_key    = "tx_date"

  attribute {
    name = "channel"
    type = "S"
  }

  attribute {
    name = "tx_date"
    type = "S"
  }

  server_side_encryption {
    enabled = true
  }

  point_in_time_recovery {
    enabled = true
  }
}

# ------------------------------------------------------------------------------
# 3. IAM Roles & Least-Privilege Policies for Lambda Functions
# ------------------------------------------------------------------------------

data "aws_iam_policy_document" "lambda_assume_role" {
  statement {
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
    actions = ["sts:AssumeRole"]
  }
}

resource "aws_iam_role" "ingest_lambda_role" {
  name               = "${var.project_name}-ingest-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json
}

data "aws_iam_policy_document" "ingest_lambda_policy" {
  # CloudWatch Logs
  statement {
    sid    = "CloudWatchLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents"
    ]
    resources = ["arn:aws:logs:${var.aws_region}:*:log-group:/aws/lambda/${var.project_name}-ingest-*"]
  }

  # Read raw batches only from raw/ prefix
  statement {
    sid       = "ReadRawTransactions"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.raw.arn}/raw/*"]
  }

  # Write curated partitions, quarantine files, and idempotency markers
  statement {
    sid    = "WriteCuratedAndQuarantine"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:GetObject"
    ]
    resources = [
      "${aws_s3_bucket.curated.arn}/curated/*",
      "${aws_s3_bucket.curated.arn}/quarantine/*"
    ]
  }

  # Atomic KPI updates in DynamoDB
  statement {
    sid       = "UpdateDynamoDBKPIs"
    effect    = "Allow"
    actions   = ["dynamodb:UpdateItem"]
    resources = [aws_dynamodb_table.channel_kpis.arn]
  }
}

resource "aws_iam_role_policy" "ingest_lambda_inline" {
  name   = "${var.project_name}-ingest-least-privilege"
  role   = aws_iam_role.ingest_lambda_role.id
  policy = data.aws_iam_policy_document.ingest_lambda_policy.json
}

resource "aws_iam_role" "query_lambda_role" {
  name               = "${var.project_name}-query-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json
}

data "aws_iam_policy_document" "query_lambda_policy" {
  statement {
    sid    = "CloudWatchLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents"
    ]
    resources = ["arn:aws:logs:${var.aws_region}:*:log-group:/aws/lambda/${var.project_name}-query-*"]
  }

  # Read-only Query access to DynamoDB KPI table
  statement {
    sid       = "QueryDynamoDBKPIs"
    effect    = "Allow"
    actions   = ["dynamodb:Query"]
    resources = [aws_dynamodb_table.channel_kpis.arn]
  }
}

resource "aws_iam_role_policy" "query_lambda_inline" {
  name   = "${var.project_name}-query-least-privilege"
  role   = aws_iam_role.query_lambda_role.id
  policy = data.aws_iam_policy_document.query_lambda_policy.json
}

# ------------------------------------------------------------------------------
# 4. AWS Lambda Packaging & Function Definitions
# ------------------------------------------------------------------------------

data "archive_file" "ingest_zip" {
  type        = "zip"
  source_dir  = "${path.module}/../lambdas/ingest_transactions"
  output_path = "${path.module}/build/ingest_transactions.zip"
}

data "archive_file" "query_zip" {
  type        = "zip"
  source_dir  = "${path.module}/../lambdas/query_kpis"
  output_path = "${path.module}/build/query_kpis.zip"
}

resource "aws_lambda_function" "ingest_transactions" {
  function_name    = "${var.project_name}-ingest-${var.environment}"
  role             = aws_iam_role.ingest_lambda_role.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  timeout          = 60
  memory_size      = 256
  filename         = data.archive_file.ingest_zip.output_path
  source_code_hash = data.archive_file.ingest_zip.output_base64sha256

  environment {
    variables = {
      CURATED_BUCKET = aws_s3_bucket.curated.bucket
      DDB_TABLE_NAME = aws_dynamodb_table.channel_kpis.name
    }
  }
}

resource "aws_lambda_function" "query_kpis" {
  function_name    = "${var.project_name}-query-${var.environment}"
  role             = aws_iam_role.query_lambda_role.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  timeout          = 15
  memory_size      = 128
  filename         = data.archive_file.query_zip.output_path
  source_code_hash = data.archive_file.query_zip.output_base64sha256

  environment {
    variables = {
      DDB_TABLE_NAME = aws_dynamodb_table.channel_kpis.name
    }
  }
}

# ------------------------------------------------------------------------------
# 5. S3 Event Notification Trigger (raw/ -> ingest_transactions Lambda)
# ------------------------------------------------------------------------------

resource "aws_lambda_permission" "allow_s3_invoke" {
  statement_id  = "AllowExecutionFromS3RawBucket"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ingest_transactions.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = aws_s3_bucket.raw.arn
}

resource "aws_s3_bucket_notification" "raw_upload_trigger" {
  bucket = aws_s3_bucket.raw.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.ingest_transactions.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "raw/"
  }

  depends_on = [aws_lambda_permission.allow_s3_invoke]
}
