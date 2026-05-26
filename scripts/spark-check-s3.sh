#!/usr/bin/env bash
# Verify SLO aggregates landed in LocalStack S3.
# Run ~2 min after spark-submit-slo.sh + producer.py are both running.
set -euo pipefail

EP="--endpoint-url http://localhost:4566"

echo "=== S3 bucket contents ==="
aws s3 ls s3://sf-slo-aggregates/metrics/ $EP --recursive | head -30

echo ""
echo "=== Latest Parquet files ==="
aws s3 ls s3://sf-slo-aggregates/metrics/ $EP --recursive \
  | sort | tail -10
