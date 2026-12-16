locals {
  raw_bucket_name = "${var.project_name}-raw-landing-${var.environment}"
}

# ---------------------------------------------------------------------------
# S3 Raw Landing Zone (Bucket, Versioning, Lifecycle Retention)
# ---------------------------------------------------------------------------

resource "aws_s3_bucket" "raw_landing" {
  bucket        = local.raw_bucket_name
  force_destroy = var.environment == "local"
}

resource "aws_s3_bucket_versioning" "raw_landing" {
  bucket = aws_s3_bucket.raw_landing.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw_retention" {
  bucket = aws_s3_bucket.raw_landing.id

  rule {
    id     = "expire-daily-raw-snapshots"
    status = "Enabled"

    filter {
      prefix = "satcat/"
    }

    expiration {
      days = var.raw_retention_days
    }

    noncurrent_version_expiration {
      noncurrent_days = var.raw_retention_days
    }
  }

  depends_on = [aws_s3_bucket_versioning.raw_landing]
}

# ---------------------------------------------------------------------------
# Least-Privilege IAM Roles & Policies (Ingestion RW, Transformation RO)
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "pipeline_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com", "ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ingestion" {
  name               = "${var.project_name}-ingestion-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.pipeline_assume_role.json
}

data "aws_iam_policy_document" "ingestion_rw" {
  statement {
    sid    = "ListRawLandingBucket"
    effect = "Allow"
    actions = [
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [aws_s3_bucket.raw_landing.arn]
  }

  statement {
    sid    = "ReadWriteRawLandingObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.raw_landing.arn}/*"]
  }
}

resource "aws_iam_policy" "ingestion_rw" {
  name        = "${var.project_name}-ingestion-rw-${var.environment}"
  description = "Least-privilege read/write access to the raw orbital landing bucket for dlt ingestion."
  policy      = data.aws_iam_policy_document.ingestion_rw.json
}

resource "aws_iam_role_policy_attachment" "ingestion_rw" {
  role       = aws_iam_role.ingestion.name
  policy_arn = aws_iam_policy.ingestion_rw.arn
}

resource "aws_iam_role" "transformation" {
  name               = "${var.project_name}-transformation-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.pipeline_assume_role.json
}

data "aws_iam_policy_document" "transformation_ro" {
  statement {
    sid    = "ListRawLandingBucket"
    effect = "Allow"
    actions = [
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [aws_s3_bucket.raw_landing.arn]
  }

  statement {
    sid       = "ReadOnlyRawLandingObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.raw_landing.arn}/*"]
  }
}

resource "aws_iam_policy" "transformation_ro" {
  name        = "${var.project_name}-transformation-ro-${var.environment}"
  description = "Least-privilege read-only access to the raw orbital landing bucket for dbt-duckdb."
  policy      = data.aws_iam_policy_document.transformation_ro.json
}

resource "aws_iam_role_policy_attachment" "transformation_ro" {
  role       = aws_iam_role.transformation.name
  policy_arn = aws_iam_policy.transformation_ro.arn
}

# ---------------------------------------------------------------------------
# Declarative Grafana Alerting (Daily Atmospheric Decays > 10)
# ---------------------------------------------------------------------------

resource "grafana_folder" "orbital_alerts" {
  title = "Orbital Alerts"
}

resource "grafana_rule_group" "orbital_decay_alerts" {
  name             = "Orbital Decay Monitoring"
  folder_uid       = grafana_folder.orbital_alerts.uid
  interval_seconds = 300
  org_id           = 1

  rule {
    name           = "High Daily Atmospheric Decays"
    condition      = "C"
    for            = "0s"
    no_data_state  = "OK"
    exec_err_state = "Error"

    annotations = {
      summary     = "Daily cataloged atmospheric decays exceeded 10 objects"
      description = "More than 10 tracked space objects decayed in the latest 24-hour catalog window in marts.fct_orbital_events."
    }

    labels = {
      severity = "warning"
      domain   = "orbital-warehouse"
    }

    data {
      ref_id     = "A"
      query_type = ""

      relative_time_range {
        from = 86400
        to   = 0
      }

      datasource_uid = "orbital-duckdb"

      model = jsonencode({
        datasource = {
          type = "motherduck-duckdb-datasource"
          uid  = "orbital-duckdb"
        }
        editorMode    = "code"
        format        = 1
        hide          = false
        intervalMs    = 1000
        maxDataPoints = 43200
        rawQuery      = true
        rawSql        = "SELECT COALESCE(COUNT(*), 0)::DOUBLE AS daily_decays FROM marts.fct_orbital_events WHERE event_type = 'DECAY' AND event_date >= CURRENT_DATE - INTERVAL '1 day';"
        refId         = "A"
      })
    }

    data {
      ref_id     = "B"
      query_type = ""

      relative_time_range {
        from = 86400
        to   = 0
      }

      datasource_uid = "__expr__"

      model = jsonencode({
        conditions = [
          {
            evaluator = {
              params = []
              type   = "gt"
            }
            operator = {
              type = "and"
            }
            query = {
              params = ["B"]
            }
            reducer = {
              params = []
              type   = "last"
            }
            type = "query"
          }
        ]
        datasource = {
          type = "__expr__"
          uid  = "__expr__"
        }
        expression = "A"
        hide       = false
        reducer    = "last"
        refId      = "B"
        settings = {
          mode = "replaceNN"
          replaceWithValue = 0
        }
        type = "reduce"
      })
    }

    data {
      ref_id     = "C"
      query_type = ""

      relative_time_range {
        from = 86400
        to   = 0
      }

      datasource_uid = "__expr__"

      model = jsonencode({
        conditions = [
          {
            evaluator = {
              params = [10]
              type   = "gt"
            }
            operator = {
              type = "and"
            }
            query = {
              params = ["C"]
            }
            reducer = {
              params = []
              type   = "last"
            }
            type = "query"
          }
        ]
        datasource = {
          type = "__expr__"
          uid  = "__expr__"
        }
        expression = "B"
        hide       = false
        refId      = "C"
        type       = "threshold"
      })
    }
  }
}
