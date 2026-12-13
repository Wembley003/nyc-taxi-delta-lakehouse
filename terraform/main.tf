terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# Medallion storage: one S3 bucket per zone. The local lakehouse/ directory
# mirrors this layout (lakehouse/bronze_trips, silver_trips, gold_*); on AWS
# the same Delta tables live at s3://<bucket>/.
resource "aws_s3_bucket" "bronze" {
  bucket = "${var.project}-bronze"
  tags   = { Zone = "bronze", Project = var.project }
}

resource "aws_s3_bucket" "silver" {
  bucket = "${var.project}-silver"
  tags   = { Zone = "silver", Project = var.project }
}

resource "aws_s3_bucket" "gold" {
  bucket = "${var.project}-gold"
  tags   = { Zone = "gold", Project = var.project }
}

resource "aws_s3_bucket_versioning" "buckets" {
  for_each = {
    bronze = aws_s3_bucket.bronze.id
    silver = aws_s3_bucket.silver.id
    gold   = aws_s3_bucket.gold.id
  }
  bucket = each.value
  versioning_configuration {
    status = "Enabled"
  }
}

# Glue catalog: the database the Spark jobs register the Delta tables in
# (on Databricks this is the Unity Catalog / Hive metastore equivalent).
resource "aws_glue_catalog_database" "lakehouse" {
  name        = replace(var.project, "-", "_")
  description = "NYC taxi Delta lakehouse: bronze, silver and gold tables"
}

# Execution role for the Spark jobs (EMR Serverless / Glue): least privilege
# over the three buckets and the Glue database.
resource "aws_iam_role" "spark_jobs" {
  name = "${var.project}-spark-jobs"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "emr-serverless.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_policy" "spark_jobs" {
  name = "${var.project}-spark-jobs"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [
          aws_s3_bucket.bronze.arn, "${aws_s3_bucket.bronze.arn}/*",
          aws_s3_bucket.silver.arn, "${aws_s3_bucket.silver.arn}/*",
          aws_s3_bucket.gold.arn, "${aws_s3_bucket.gold.arn}/*",
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase", "glue:GetTable", "glue:GetTables",
          "glue:CreateTable", "glue:UpdateTable", "glue:BatchCreatePartition",
        ]
        Resource = ["*"]
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "spark_jobs" {
  role       = aws_iam_role.spark_jobs.name
  policy_arn = aws_iam_policy.spark_jobs.arn
}
