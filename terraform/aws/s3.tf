# Resume: Multi-tenant Kafka topic isolation at scale
# Each tenant gets an isolated S3 bucket — cross-tenant IAM policies enforced separately

resource "aws_s3_bucket" "tenant_metrics" {
  for_each      = toset(var.tenants)
  bucket        = "${var.project}-metrics-${each.key}"
  force_destroy = true

  tags = {
    Tenant  = each.key
    Project = var.project
  }
}

resource "aws_s3_bucket" "spark_checkpoints" {
  bucket        = "${var.project}-spark-checkpoints"
  force_destroy = true
  tags          = { Project = var.project }
}

resource "aws_s3_bucket" "slo_aggregates" {
  bucket        = "${var.project}-slo-aggregates"
  force_destroy = true
  tags          = { Project = var.project }
}

# Lifecycle rules omitted — LocalStack Community does not implement PutBucketLifecycleConfiguration.
# In real AWS: add aws_s3_bucket_lifecycle_configuration with filter {} + expiration blocks.
