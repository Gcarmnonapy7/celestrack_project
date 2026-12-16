variable "environment" {
  description = "Deployment environment (e.g. local, dev, prod). Targets LocalStack when set to local."
  type        = string
  default     = "local"
}

variable "project_name" {
  description = "Project prefix used for naming cloud and local resources."
  type        = string
  default     = "orbital-warehouse"
}

variable "raw_retention_days" {
  description = "Number of days to retain daily raw SATCAT snapshots in S3 before expiration."
  type        = number
  default     = 90
}

variable "aws_region" {
  description = "AWS region for S3 and IAM resources."
  type        = string
  default     = "us-east-1"
}

variable "localstack_endpoint" {
  description = "LocalStack edge endpoint URL used when environment == local."
  type        = string
  default     = "http://localhost:4566"
}

variable "grafana_url" {
  description = "Grafana HTTP base URL for declarative alerting management."
  type        = string
  default     = "http://localhost:3000"
}

variable "grafana_auth" {
  description = "Grafana basic auth credentials (user:password) or service account token."
  type        = string
  default     = "admin:admin"
  sensitive   = true
}
