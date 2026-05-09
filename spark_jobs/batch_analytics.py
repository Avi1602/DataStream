"""Spark batch analytics job for historical data processing.

Reads Parquet files from the data lake, performs aggregations,
trend analysis, and writes results back for dashboard consumption.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType, TimestampType


def create_spark_session(app_name: str = "DataStream-BatchAnalytics") -> SparkSession:
    """Create and configure a Spark session.

    Args:
        app_name: Application name for the Spark UI.

    Returns:
        Configured SparkSession instance.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )


def ecommerce_analytics(spark: SparkSession, input_path: str, output_path: str) -> None:
    """Run e-commerce batch analytics.

    Computes revenue summaries, product performance, and
    customer segmentation from historical transaction data.

    Args:
        spark: Active SparkSession.
        input_path: Path to input Parquet files.
        output_path: Path for output results.
    """
    df = spark.read.parquet(f"{input_path}/event_type=ecommerce")

    # Revenue by category
    revenue_by_category = (
        df.filter(F.col("action") == "purchase")
        .groupBy("product_category")
        .agg(
            F.sum(F.col("price") * F.col("quantity")).alias("total_revenue"),
            F.count("*").alias("transaction_count"),
            F.avg("price").alias("avg_price"),
            F.countDistinct("user_id").alias("unique_customers"),
        )
        .orderBy(F.desc("total_revenue"))
    )
    revenue_by_category.write.mode("overwrite").parquet(f"{output_path}/revenue_by_category")

    # Hourly revenue trend
    hourly_revenue = (
        df.filter(F.col("action") == "purchase")
        .withColumn("hour", F.hour(F.col("timestamp")))
        .groupBy("hour")
        .agg(
            F.sum(F.col("price") * F.col("quantity")).alias("hourly_revenue"),
            F.count("*").alias("order_count"),
        )
        .orderBy("hour")
    )
    hourly_revenue.write.mode("overwrite").parquet(f"{output_path}/hourly_revenue")

    # Conversion funnel
    funnel = (
        df.groupBy("action")
        .agg(
            F.countDistinct("session_id").alias("unique_sessions"),
            F.count("*").alias("total_events"),
        )
        .orderBy(F.desc("unique_sessions"))
    )
    funnel.write.mode("overwrite").parquet(f"{output_path}/conversion_funnel")

    # Country performance
    country_stats = (
        df.filter(F.col("action") == "purchase")
        .groupBy("country")
        .agg(
            F.sum(F.col("price") * F.col("quantity")).alias("total_revenue"),
            F.count("*").alias("orders"),
            F.avg("price").alias("avg_order_value"),
        )
        .orderBy(F.desc("total_revenue"))
    )
    country_stats.write.mode("overwrite").parquet(f"{output_path}/country_performance")


def iot_analytics(spark: SparkSession, input_path: str, output_path: str) -> None:
    """Run IoT sensor analytics.

    Computes sensor statistics, identifies anomalous readings,
    and calculates location-level summaries.

    Args:
        spark: Active SparkSession.
        input_path: Path to input Parquet files.
        output_path: Path for output results.
    """
    df = spark.read.parquet(f"{input_path}/event_type=iot")

    # Sensor statistics by type
    sensor_stats = (
        df.groupBy("sensor_type")
        .agg(
            F.avg("value").alias("avg_value"),
            F.stddev("value").alias("std_dev"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.count("*").alias("reading_count"),
            F.sum(F.when(F.col("is_alert"), 1).otherwise(0)).alias("alert_count"),
        )
        .withColumn("alert_rate", F.col("alert_count") / F.col("reading_count") * 100)
        .orderBy("sensor_type")
    )
    sensor_stats.write.mode("overwrite").parquet(f"{output_path}/sensor_statistics")

    # Location summary
    location_summary = (
        df.groupBy("location")
        .agg(
            F.countDistinct("device_id").alias("active_devices"),
            F.count("*").alias("total_readings"),
            F.avg("battery_level").alias("avg_battery"),
            F.sum(F.when(F.col("is_alert"), 1).otherwise(0)).alias("alerts"),
        )
        .orderBy(F.desc("total_readings"))
    )
    location_summary.write.mode("overwrite").parquet(f"{output_path}/location_summary")


def clickstream_analytics(spark: SparkSession, input_path: str, output_path: str) -> None:
    """Run clickstream analytics.

    Analyzes user journeys, page performance, and browser/device distributions.

    Args:
        spark: Active SparkSession.
        input_path: Path to input Parquet files.
        output_path: Path for output results.
    """
    df = spark.read.parquet(f"{input_path}/event_type=clickstream")

    # Page performance
    page_perf = (
        df.filter(F.col("action") == "page_view")
        .groupBy("page_url")
        .agg(
            F.count("*").alias("page_views"),
            F.avg("duration_ms").alias("avg_duration_ms"),
            F.countDistinct("user_id").alias("unique_visitors"),
            F.countDistinct("session_id").alias("sessions"),
        )
        .orderBy(F.desc("page_views"))
        .limit(50)
    )
    page_perf.write.mode("overwrite").parquet(f"{output_path}/page_performance")

    # Browser distribution
    browser_dist = (
        df.groupBy("browser", "os")
        .agg(
            F.countDistinct("user_id").alias("unique_users"),
            F.count("*").alias("total_events"),
        )
        .orderBy(F.desc("unique_users"))
    )
    browser_dist.write.mode("overwrite").parquet(f"{output_path}/browser_distribution")


def main() -> None:
    """Execute all batch analytics jobs."""
    spark = create_spark_session()
    input_path = "./data/output"
    output_path = "./data/analytics"

    try:
        ecommerce_analytics(spark, input_path, output_path)
        iot_analytics(spark, input_path, output_path)
        clickstream_analytics(spark, input_path, output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
