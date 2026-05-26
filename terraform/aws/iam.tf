data "aws_iam_policy_document" "ec2_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

# Spark job execution role — full access to all sf-* buckets
resource "aws_iam_role" "spark_execution" {
  name               = "${var.project}-spark-execution"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
  tags               = { Project = var.project }
}

resource "aws_iam_policy" "spark_s3" {
  name = "${var.project}-spark-s3-access"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
      Resource = ["arn:aws:s3:::${var.project}-*", "arn:aws:s3:::${var.project}-*/*"]
    }]
  })
}

resource "aws_iam_role_policy_attachment" "spark_s3" {
  role       = aws_iam_role.spark_execution.name
  policy_arn = aws_iam_policy.spark_s3.arn
}

# Per-tenant read-only policies — tenant-a cannot read tenant-b bucket
resource "aws_iam_policy" "tenant_readonly" {
  for_each = toset(var.tenants)
  name     = "${var.project}-${each.key}-readonly"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:ListBucket"]
      Resource = [
        "arn:aws:s3:::${var.project}-metrics-${each.key}",
        "arn:aws:s3:::${var.project}-metrics-${each.key}/*"
      ]
    }]
  })
}
