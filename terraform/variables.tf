variable "region" {
  description = "AWS region for the lake"
  type        = string
  default     = "ap-south-1" # Mumbai
}

variable "bucket_prefix" {
  description = "Start of the bucket name; a random suffix is added"
  type        = string
  default     = "retail-lakehouse"
}

variable "bronze_retention_days" {
  description = "Days to keep raw bronze files before S3 deletes them"
  type        = number
  default     = 30
}
