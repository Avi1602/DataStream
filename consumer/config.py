"""Consumer configuration settings."""

from __future__ import annotations

from pydantic_settings import BaseSettings


class ConsumerConfig(BaseSettings):
    """Configuration for the Kafka consumer."""

    kafka_bootstrap_servers: str = "localhost:9092"
    consumer_group_id: str = "datastream-consumers"
    consumer_auto_offset_reset: str = "earliest"

    topic_ecommerce: str = "ecommerce-events"
    topic_clickstream: str = "clickstream-events"
    topic_iot: str = "iot-sensor-events"

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "datastream"
    postgres_user: str = "datastream"
    postgres_password: str = "datastream_secret"

    elasticsearch_url: str = "http://localhost:9200"

    anomaly_threshold: float = 3.0
    aggregation_window: int = 60

    output_dir: str = "./data/output"

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"


config = ConsumerConfig()
