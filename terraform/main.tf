# The lake on AWS: one private S3 bucket and an IAM user that can reach only that bucket.
#   cd terraform && terraform init && terraform apply
# Glue (job, crawler, catalog database) is added in glue.tf on Day 2.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      project = "retail-orders-lakehouse"
    }
  }
}

# Bucket names are global across AWS, so add a short random suffix.
resource "random_id" "suffix" {
  byte_length = 3
}

resource "aws_s3_bucket" "lake" {
  bucket        = "${var.bucket_prefix}-${random_id.suffix.hex}"
  force_destroy = true # lets `terraform destroy` remove it even with files inside
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Raw extracts are only needed until silver is built; delete them after a while.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "expire-bronze"
    status = "Enabled"
    filter {
      prefix = "bronze/"
    }
    expiration {
      days = var.bronze_retention_days
    }
  }
}

# The user the pipeline runs as. Least privilege: this bucket and nothing else.
resource "aws_iam_user" "pipeline" {
  name = "retail-lakehouse-pipeline"
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "ListTheLakeBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid       = "ReadWriteLakeObjects"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
}

resource "aws_iam_user_policy" "pipeline" {
  name   = "lake-access"
  user   = aws_iam_user.pipeline.name
  policy = data.aws_iam_policy_document.pipeline.json
}

# The secret ends up in the local state file, which .gitignore keeps off GitHub.
resource "aws_iam_access_key" "pipeline" {
  user = aws_iam_user.pipeline.name
}
