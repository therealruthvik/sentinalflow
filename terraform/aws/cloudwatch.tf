resource "aws_cloudwatch_log_group" "tenant" {
  for_each          = toset(var.tenants)
  name              = "/sentinalflow/${each.key}/app"
  retention_in_days = 7
  tags              = { Tenant = each.key, Project = var.project }
}

resource "aws_cloudwatch_log_group" "spark" {
  name              = "/sentinalflow/spark"
  retention_in_days = 3
  tags              = { Project = var.project }
}

# Resume: Automated rollback on SLO breach
# Alarm fires when error rate >1% for 2 consecutive 60s windows
resource "aws_cloudwatch_metric_alarm" "slo_error_rate" {
  for_each            = toset(var.tenants)
  alarm_name          = "${var.project}-${each.key}-slo-breach"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "ErrorRate"
  namespace           = "SentinalFlow/${each.key}"
  period              = 60
  statistic           = "Average"
  threshold           = 0.01
  alarm_description   = "SLO breach: ${each.key} error rate >1% — triggers ArgoCD rollback"
  tags                = { Tenant = each.key, Project = var.project }
}

resource "aws_cloudwatch_metric_alarm" "slo_p99_latency" {
  for_each            = toset(var.tenants)
  alarm_name          = "${var.project}-${each.key}-p99-latency"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "P99Latency"
  namespace           = "SentinalFlow/${each.key}"
  period              = 60
  extended_statistic  = "p99"
  threshold           = 500
  alarm_description   = "SLO breach: ${each.key} p99 latency >500ms"
  tags                = { Tenant = each.key, Project = var.project }
}
