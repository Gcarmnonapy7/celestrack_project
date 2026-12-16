output "raw_bucket_name" {
  description = "Name of the S3 raw landing bucket."
  value       = aws_s3_bucket.raw_landing.bucket
}

output "raw_bucket_arn" {
  description = "ARN of the S3 raw landing bucket."
  value       = aws_s3_bucket.raw_landing.arn
}

output "s3_endpoint_url" {
  description = "S3 endpoint URL (LocalStack in local environment, standard AWS S3 otherwise)."
  value       = var.environment == "local" ? var.localstack_endpoint : "https://s3.${var.aws_region}.amazonaws.com"
}

output "ingestion_role_arn" {
  description = "IAM role ARN with least-privilege read/write access to the raw landing bucket."
  value       = aws_iam_role.ingestion.arn
}

output "transformation_role_arn" {
  description = "IAM role ARN with least-privilege read-only access to the raw landing bucket."
  value       = aws_iam_role.transformation.arn
}
