output "tenant_metric_buckets" {
  value = { for k, v in aws_s3_bucket.tenant_metrics : k => v.bucket }
}

output "spark_checkpoint_bucket" {
  value = aws_s3_bucket.spark_checkpoints.bucket
}

output "slo_aggregate_bucket" {
  value = aws_s3_bucket.slo_aggregates.bucket
}

output "spark_execution_role_arn" {
  value = aws_iam_role.spark_execution.arn
}

output "tenant_log_groups" {
  value = { for k, v in aws_cloudwatch_log_group.tenant : k => v.name }
}
