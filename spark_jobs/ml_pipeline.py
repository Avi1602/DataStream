"""ML feature engineering pipeline using Spark.

Transforms raw event data into ML-ready features for
downstream model training and inference.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window


def create_spark_session(app_name: str = "DataStream-MLPipeline") -> SparkSession:
    """Create Spark session for ML pipeline.

    Args:
        app_name: Application name.

    Returns:
        Configured SparkSession.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def build_user_features(spark: SparkSession, input_path: str, output_path: str) -> None:
    """Build user-level features from e-commerce data.

    Creates features like purchase frequency, average order value,
    category preferences, and session patterns.

    Args:
        spark: Active SparkSession.
        input_path: Path to raw event data.
        output_path: Path for feature output.
    """
    df = spark.read.parquet(f"{input_path}/event_type=ecommerce")

    # User purchase features
    user_features = (
        df.groupBy("user_id")
        .agg(
            # Purchase metrics
            F.count(F.when(F.col("action") == "purchase", 1)).alias("total_purchases"),
            F.sum(
                F.when(F.col("action") == "purchase", F.col("price") * F.col("quantity")).otherwise(0)
            ).alias("total_spend"),
            F.avg(
                F.when(F.col("action") == "purchase", F.col("price"))
            ).alias("avg_order_value"),

            # Engagement metrics
            F.count("*").alias("total_events"),
            F.countDistinct("session_id").alias("total_sessions"),
            F.count(F.when(F.col("action") == "view", 1)).alias("total_views"),
            F.count(F.when(F.col("action") == "add_to_cart", 1)).alias("total_cart_adds"),

            # Category diversity
            F.countDistinct("product_category").alias("categories_browsed"),

            # Device usage
            F.countDistinct("device_type").alias("devices_used"),

            # Geographic
            F.first("country").alias("primary_country"),
        )
    )

    # Derived features
    user_features = (
        user_features
        .withColumn(
            "conversion_rate",
            F.when(F.col("total_views") > 0, F.col("total_purchases") / F.col("total_views"))
            .otherwise(0.0),
        )
        .withColumn(
            "cart_abandonment_rate",
            F.when(
                F.col("total_cart_adds") > 0,
                1 - (F.col("total_purchases") / F.col("total_cart_adds")),
            ).otherwise(0.0),
        )
        .withColumn(
            "avg_events_per_session",
            F.when(F.col("total_sessions") > 0, F.col("total_events") / F.col("total_sessions"))
            .otherwise(0.0),
        )
    )

    user_features.write.mode("overwrite").parquet(f"{output_path}/user_features")


def build_product_features(spark: SparkSession, input_path: str, output_path: str) -> None:
    """Build product-level features.

    Creates features like view-to-purchase ratio, average rating proxy,
    and demand patterns.

    Args:
        spark: Active SparkSession.
        input_path: Path to raw event data.
        output_path: Path for feature output.
    """
    df = spark.read.parquet(f"{input_path}/event_type=ecommerce")

    product_features = (
        df.groupBy("product_id", "product_category", "product_name")
        .agg(
            F.count(F.when(F.col("action") == "view", 1)).alias("view_count"),
            F.count(F.when(F.col("action") == "add_to_cart", 1)).alias("cart_count"),
            F.count(F.when(F.col("action") == "purchase", 1)).alias("purchase_count"),
            F.count(F.when(F.col("action") == "refund", 1)).alias("refund_count"),
            F.avg("price").alias("avg_price"),
            F.countDistinct("user_id").alias("unique_viewers"),
            F.countDistinct("country").alias("countries_sold"),
        )
        .withColumn(
            "view_to_cart_rate",
            F.when(F.col("view_count") > 0, F.col("cart_count") / F.col("view_count")).otherwise(0.0),
        )
        .withColumn(
            "cart_to_purchase_rate",
            F.when(F.col("cart_count") > 0, F.col("purchase_count") / F.col("cart_count")).otherwise(0.0),
        )
        .withColumn(
            "refund_rate",
            F.when(F.col("purchase_count") > 0, F.col("refund_count") / F.col("purchase_count")).otherwise(0.0),
        )
    )

    product_features.write.mode("overwrite").parquet(f"{output_path}/product_features")


def build_sensor_features(spark: SparkSession, input_path: str, output_path: str) -> None:
    """Build sensor-level features for IoT anomaly detection.

    Creates statistical features, trend indicators, and
    rolling window metrics for each sensor.

    Args:
        spark: Active SparkSession.
        input_path: Path to raw IoT data.
        output_path: Path for feature output.
    """
    df = spark.read.parquet(f"{input_path}/event_type=iot")

    # Base sensor statistics
    sensor_features = (
        df.groupBy("device_id", "sensor_type", "location")
        .agg(
            F.avg("value").alias("mean_value"),
            F.stddev("value").alias("std_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.count("*").alias("reading_count"),
            F.avg("battery_level").alias("avg_battery"),
            F.min("battery_level").alias("min_battery"),
            F.sum(F.when(F.col("is_alert"), 1).otherwise(0)).alias("alert_count"),
        )
        .withColumn(
            "value_range", F.col("max_value") - F.col("min_value")
        )
        .withColumn(
            "coefficient_of_variation",
            F.when(F.col("mean_value") != 0, F.col("std_value") / F.abs(F.col("mean_value")))
            .otherwise(0.0),
        )
        .withColumn(
            "alert_rate", F.col("alert_count") / F.col("reading_count")
        )
    )

    sensor_features.write.mode("overwrite").parquet(f"{output_path}/sensor_features")


def main() -> None:
    """Execute all ML feature pipelines."""
    spark = create_spark_session()
    input_path = "./data/output"
    output_path = "./data/features"

    try:
        build_user_features(spark, input_path, output_path)
        build_product_features(spark, input_path, output_path)
        build_sensor_features(spark, input_path, output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
