"""Spark Structured Streaming job for real-time fraud detection."""

from __future__ import annotations

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

from spark_jobs.config import StreamingConfig, parse_args
from spark_jobs.metrics_listener import StreamingMetricsListener
from spark_jobs.postgres_sink import ForeachBatchWriter
from spark_jobs.schemas import EVALUATED_OUTPUT_SCHEMA, KAFKA_EVENT_SCHEMA, STATE_SCHEMA
from spark_jobs.stateful_processor import process_user_group


def build_spark_session(config: StreamingConfig) -> SparkSession:
    return (
        SparkSession.builder.appName("FraudRadar-Streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.executorEnv.PYTHONPATH", "/app")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .getOrCreate()
    )


def build_fraud_stream(spark: SparkSession, config: StreamingConfig) -> DataFrame:
    """Read Kafka transactions, parse schema, apply watermark, and evaluate per-user rules."""
    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.kafka_topic)
        .option("startingOffsets", config.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_kafka.selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), KAFKA_EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .filter(F.col("txn_id").isNotNull() & F.col("user_id").isNotNull())
        .withColumn("event_time", F.to_timestamp(F.col("event_time")))
        .withColumn("produced_at", F.to_timestamp(F.col("produced_at")))
        .filter(F.col("event_time").isNotNull() & F.col("produced_at").isNotNull())
        .withWatermark("event_time", config.watermark_delay)
    )

    return parsed.groupBy("user_id").applyInPandasWithState(
        func=process_user_group,
        outputStructType=EVALUATED_OUTPUT_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="append",
        timeoutConf=GroupStateTimeout.EventTimeTimeout,
    )


def run_streaming(config: StreamingConfig) -> None:
    spark = build_spark_session(config)
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(StreamingMetricsListener(config.metrics_log_path))

    evaluated = build_fraud_stream(spark, config)

    if config.console_only:
        query = (
            evaluated.filter(F.col("is_flagged") == True)  # noqa: E712
            .writeStream.outputMode("append")
            .format("console")
            .option("truncate", "false")
            .option("checkpointLocation", config.checkpoint_dir)
            .trigger(processingTime=config.trigger_interval)
            .start()
        )
        query.awaitTermination()
        return

    writer = ForeachBatchWriter(config)
    query = (
        evaluated.writeStream.outputMode("append")
        .foreachBatch(writer.write_batch)
        .option("checkpointLocation", config.checkpoint_dir)
        .trigger(processingTime=config.trigger_interval)
        .start()
    )
    try:
        query.awaitTermination()
    finally:
        writer.close()


def main(argv: list[str] | None = None) -> int:
    config = parse_args(argv)
    run_streaming(config)
    return 0


if __name__ == "__main__":
    sys.exit(main())
