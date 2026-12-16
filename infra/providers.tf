terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
    grafana = {
      source  = "grafana/grafana"
      version = "~> 3.15"
    }
  }
}

provider "aws" {
  region                      = var.aws_region
  access_key                  = var.environment == "local" ? "test" : null
  secret_key                  = var.environment == "local" ? "test" : null
  s3_use_path_style           = var.environment == "local"
  skip_credentials_validation = var.environment == "local"
  skip_metadata_api_check     = var.environment == "local"
  skip_requesting_account_id  = var.environment == "local"

  endpoints {
    s3  = var.environment == "local" ? var.localstack_endpoint : null
    iam = var.environment == "local" ? var.localstack_endpoint : null
  }
}

provider "grafana" {
  url  = var.grafana_url
  auth = var.grafana_auth
}
