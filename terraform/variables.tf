variable "aws_region" {
  description = "AWS region for the lakehouse buckets and Glue database"
  type        = string
  default     = "us-east-1"
}

variable "project" {
  description = "Project slug, used as the prefix of bucket and role names"
  type        = string
  default     = "nyc-taxi-lakehouse"
}
