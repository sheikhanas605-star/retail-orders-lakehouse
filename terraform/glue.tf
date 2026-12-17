# AWS Glue runs spark/bronze_to_silver.py on S3, and a crawler registers the silver tables
# in the Glue Data Catalog. Nothing here costs money until a job or crawler run is started:
#   aws glue start-job-run --job-name retail-bronze-to-silver --arguments '{"--date":"2026-12-14"}'

locals {
  silver_tables = ["customers", "products", "orders", "order_items", "payments"]
}

# --- The role Glue runs as -------------------------------------------------------------

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "retail-lakehouse-glue"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

# AWS's standard Glue permissions: CloudWatch logs, the Data Catalog, and its own buckets.
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Plus our lake bucket, and nothing else.
data "aws_iam_policy_document" "glue_lake" {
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

resource "aws_iam_role_policy" "glue_lake" {
  name   = "lake-access"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_lake.json
}

# --- The job ---------------------------------------------------------------------------

# The same file that runs locally. etag makes Terraform re-upload it whenever it changes.
resource "aws_s3_object" "bronze_to_silver_script" {
  bucket = aws_s3_bucket.lake.id
  key    = "glue/scripts/bronze_to_silver.py"
  source = "${path.module}/../spark/bronze_to_silver.py"
  etag   = filemd5("${path.module}/../spark/bronze_to_silver.py")
}

resource "aws_glue_job" "bronze_to_silver" {
  name         = "retail-bronze-to-silver"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "5.0" # Spark 3.5, Python 3.11

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.bucket}/${aws_s3_object.bronze_to_silver_script.key}"
    python_version  = "3"
  }

  # The smallest Spark job Glue allows. Cost caps: one run at a time, no retries, 10 minutes.
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 10
  max_retries       = 0
  execution_property {
    max_concurrent_runs = 1
  }

  # Passed to the script on every run; --date is given per run.
  default_arguments = {
    "--lake"         = "s3://${aws_s3_bucket.lake.bucket}"
    "--TempDir"      = "s3://${aws_s3_bucket.lake.bucket}/glue/tmp/"
    "--job-language" = "python"
  }
}

# --- The catalog -----------------------------------------------------------------------

resource "aws_glue_catalog_database" "lake" {
  name = "retail_lakehouse"
}

# Reads the silver folders and creates one table per folder (silver_orders, ...),
# with dt as a partition column. Runs only when started by hand.
resource "aws_glue_crawler" "silver" {
  name          = "retail-silver"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.lake.name
  table_prefix  = "silver_"

  dynamic "s3_target" {
    for_each = local.silver_tables
    content {
      path = "s3://${aws_s3_bucket.lake.bucket}/silver/${s3_target.value}/"
    }
  }
}
