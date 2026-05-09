"""Producer configuration settings."""

from __future__ import annotations

from pydantic_settings import BaseSettings


class ProducerConfig(BaseSettings):
    """Configuration for the Kafka producer."""

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_num_partitions: int = 3
    kafka_replication_factor: int = 1

    producer_rate: int = 100
    producer_batch_size: int = 50

    topic_ecommerce: str = "ecommerce-events"
    topic_clickstream: str = "clickstream-events"
    topic_iot: str = "iot-sensor-events"

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"


config = ProducerConfig()
