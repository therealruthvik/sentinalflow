"""
SentinalFlow SLO Aggregator — Spark Structured Streaming job.

Resume: Spark Structured Streaming SLO aggregation pipeline

Reads:  tenant-a-metrics, tenant-b-metrics  (Kafka / Redpanda)
Writes: s3a://sf-slo-aggregates/metrics/    (Parquet, partitioned by tenant)
        slo-aggregates                       (Kafka, JSON — consumed by Grafana datasource)

SLO targets (configurable via --conf):
  Error rate   < 0.1%   (99.9% availability)
  P99 latency  < 500 ms
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, col, from_json, lit, struct, sum as _sum, to_json, window,
)
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType,
)

KAFKA_BROKERS        = "redpanda:9092"
SUBSCRIBE_TOPICS     = "tenant-a-metrics,tenant-b-metrics"
S3_OUTPUT            = "s3a://sf-slo-aggregates/metrics/"
S3_CHECKPOINT_BASE   = "s3a://sf-spark-checkpoints/slo-job"
KAFKA_OUTPUT_TOPIC   = "slo-aggregates"

# Must match schemas.py metric_event()
METRIC_SCHEMA = StructType([
    StructField("tenant_id",      StringType()),
    StructField("timestamp_ms",   LongType()),
    StructField("service",        StringType()),
    StructField("request_rate",   DoubleType()),
    StructField("error_rate",     DoubleType()),
    StructField("p99_latency_ms", DoubleType()),
    StructField("p50_latency_ms", DoubleType()),
    StructField("total_requests", LongType()),
    StructField("error_count",    LongType()),
])

# 99.9% SLO → error budget = 0.001
SLO_ERROR_BUDGET = 0.001


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("SentinalFlow-SLO-Aggregator")
        # S3 → LocalStack
        .config("spark.hadoop.fs.s3a.endpoint",             "http://localstack:4566")
        .config("spark.hadoop.fs.s3a.access.key",           "test")
        .config("spark.hadoop.fs.s3a.secret.key",           "test")
        .config("spark.hadoop.fs.s3a.path.style.access",    "true")
        .config("spark.hadoop.fs.s3a.impl",                 "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Avoid S3 list-objects version issues with LocalStack
        .config("spark.hadoop.fs.s3a.list.version",         "1")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ── Ingest ───────────────────────────────────────────────────────────────
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe",               SUBSCRIBE_TOPICS)
        .option("startingOffsets",         "latest")
        .option("failOnDataLoss",          "false")
        .load()
    )

    parsed = (
        raw
        .select(from_json(col("value").cast("string"), METRIC_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_time", (col("timestamp_ms") / 1000).cast("timestamp"))
    )

    # ── Aggregate: 1-min tumbling window, per tenant+service ─────────────────
    # Resume: Spark Structured Streaming SLO aggregation pipeline
    aggregated = (
        parsed
        .withWatermark("event_time", "20 seconds")
        .groupBy(
            window("event_time", "1 minute"),
            "tenant_id",
            "service",
        )
        .agg(
            avg("request_rate")  .alias("avg_rps"),
            avg("error_rate")    .alias("avg_error_rate"),
            avg("p99_latency_ms").alias("avg_p99_ms"),
            avg("p50_latency_ms").alias("avg_p50_ms"),
            _sum("total_requests").alias("total_requests"),
            _sum("error_count")  .alias("total_errors"),
            # Burn rate > 1  → consuming error budget
            # Burn rate > 14.4 → 1 hour of budget in 5 min (fast burn alert)
            (avg("error_rate") / lit(SLO_ERROR_BUDGET)).alias("slo_burn_rate"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end")  .alias("window_end"),
            "tenant_id",
            "service",
            "avg_rps",
            "avg_error_rate",
            "avg_p99_ms",
            "avg_p50_ms",
            "total_requests",
            "total_errors",
            "slo_burn_rate",
        )
    )

    # ── Sink 1: S3 Parquet (durable store, partitioned by tenant) ───────────
    s3_query = (
        aggregated.writeStream
        .format("parquet")
        .option("path",              S3_OUTPUT)
        .option("checkpointLocation", f"{S3_CHECKPOINT_BASE}/s3/")
        .partitionBy("tenant_id")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # ── Sink 2: Kafka slo-aggregates topic (consumed by Grafana / alerting) ──
    kafka_query = (
        aggregated
        .select(
            col("tenant_id").alias("key"),
            to_json(struct("*")).alias("value"),
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("topic",                   KAFKA_OUTPUT_TOPIC)
        .option("checkpointLocation",      f"{S3_CHECKPOINT_BASE}/kafka/")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # ── Sink 3: console (local debug — remove in prod) ───────────────────────
    console_query = (
        aggregated.writeStream
        .format("console")
        .option("truncate",          "false")
        .option("numRows",           "10")
        .option("checkpointLocation", f"{S3_CHECKPOINT_BASE}/console/")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
