"""Spark Structured Streaming analytics job.

Connects to Kafka topics and performs real-time stream
processing with windowed aggregations using Spark.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType, BooleanType


ECOMMERCE_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("action", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("price", FloatType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("country", StringType(), True),
])

IOT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("sensor_type", StringType(), True),
    StructField("value", FloatType(), True),
    StructField("location", StringType(), True),
    StructField("is_alert", BooleanType(), True),
])


def create_spark_session(app_name: str = "DataStream-Streaming") -> SparkSession:
    """Create Spark session with Kafka integration.

    Args:
        app_name: Application name.

    Returns:
        Configured SparkSession.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.streaming.checkpointLocation", "./data/checkpoints")
        .getOrCreate()
    )


def stream_ecommerce_revenue(spark: SparkSession, kafka_servers: str = "localhost:9092") -> None:
    """Stream e-commerce revenue aggregations.

    Reads purchase events from Kafka, computes 1-minute windowed
    revenue aggregations by category, and writes to console/files.

    Args:
        spark: Active SparkSession.
        kafka_servers: Kafka bootstrap servers.
    """
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", "ecommerce-events")
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), ECOMMERCE_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .filter(F.col("action") == "purchase")
    )

    # Windowed revenue aggregation
    windowed_revenue = (
        parsed
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "1 minute", "30 seconds"),
            "product_category",
        )
        .agg(
            F.sum(F.col("price") * F.col("quantity")).alias("window_revenue"),
            F.count("*").alias("order_count"),
            F.avg("price").alias("avg_price"),
            F.countDistinct("user_id").alias("unique_buyers"),
        )
    )

    query = (
        windowed_revenue.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="30 seconds")
        .start()
    )

    query.awaitTermination()


def stream_iot_alerts(spark: SparkSession, kafka_servers: str = "localhost:9092") -> None:
    """Stream IoT sensor alerts with aggregation.

    Monitors sensor readings and computes windowed statistics
    for alert detection and device health tracking.

    Args:
        spark: Active SparkSession.
        kafka_servers: Kafka bootstrap servers.
    """
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", "iot-sensor-events")
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), IOT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
    )

    # Sensor statistics per location with tumbling window
    sensor_stats = (
        parsed
        .withWatermark("event_time", "5 minutes")
        .groupBy(
            F.window("event_time", "2 minutes"),
            "location",
            "sensor_type",
        )
        .agg(
            F.avg("value").alias("avg_reading"),
            F.stddev("value").alias("std_dev"),
            F.min("value").alias("min_reading"),
            F.max("value").alias("max_reading"),
            F.count("*").alias("reading_count"),
            F.sum(F.when(F.col("is_alert"), 1).otherwise(0)).alias("alert_count"),
        )
    )

    query = (
        sensor_stats.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="1 minute")
        .start()
    )

    query.awaitTermination()


def main() -> None:
    """Run streaming analytics jobs."""
    spark = create_spark_session()
    try:
        stream_ecommerce_revenue(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
