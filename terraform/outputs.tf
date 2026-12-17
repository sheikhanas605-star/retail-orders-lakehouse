output "bucket_name" {
  value = aws_s3_bucket.lake.bucket
}

output "lake_uri" {
  description = "Put this in .env as LAKE_URI"
  value       = "s3://${aws_s3_bucket.lake.bucket}"
}

output "pipeline_access_key_id" {
  description = "Put this in .env as AWS_ACCESS_KEY_ID"
  value       = aws_iam_access_key.pipeline.id
}

output "pipeline_secret_access_key" {
  description = "Put this in .env as AWS_SECRET_ACCESS_KEY (show it with: terraform output -raw pipeline_secret_access_key)"
  value       = aws_iam_access_key.pipeline.secret
  sensitive   = true
}

output "glue_job_name" {
  value = aws_glue_job.bronze_to_silver.name
}

output "glue_crawler_name" {
  value = aws_glue_crawler.silver.name
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}
