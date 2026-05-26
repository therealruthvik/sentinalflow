#!/usr/bin/env bash
# Submit SLO aggregator to the local Spark standalone cluster.
# First run downloads ~150MB of JARs from Maven Central — takes ~3-5 min.
# Resume: Spark Structured Streaming SLO aggregation pipeline
set -euo pipefail

SPARK_MASTER="spark://spark-master:7077"
JOB="/opt/spark-jobs/slo_aggregator.py"

# Kafka + S3 connector packages
PACKAGES=(
  "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
  "org.apache.hadoop:hadoop-aws:3.3.4"
  "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)
PKG_LIST=$(IFS=,; echo "${PACKAGES[*]}")

echo "Submitting SLO aggregator to ${SPARK_MASTER}..."
echo "Packages: ${PKG_LIST}"
echo "(First run downloads JARs — ~3-5 min)"

docker exec sf-spark-master \
  /opt/spark/bin/spark-submit \
    --master "${SPARK_MASTER}" \
    --deploy-mode client \
    --packages "${PKG_LIST}" \
    --conf "spark.sql.streaming.schemaInference=true" \
    --conf "spark.hadoop.fs.s3a.endpoint=http://localstack:4566" \
    --conf "spark.hadoop.fs.s3a.access.key=test" \
    --conf "spark.hadoop.fs.s3a.secret.key=test" \
    --conf "spark.hadoop.fs.s3a.path.style.access=true" \
    --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
    --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider" \
    --conf "spark.hadoop.fs.s3a.list.version=1" \
    "${JOB}"
