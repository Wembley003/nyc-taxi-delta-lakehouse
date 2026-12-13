output "bronze_bucket" {
  value = aws_s3_bucket.bronze.bucket
}

output "silver_bucket" {
  value = aws_s3_bucket.silver.bucket
}

output "gold_bucket" {
  value = aws_s3_bucket.gold.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.lakehouse.name
}

output "spark_jobs_role_arn" {
  value = aws_iam_role.spark_jobs.arn
}
