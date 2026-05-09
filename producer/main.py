"""Kafka producer - Main entry point for event generation.

Runs multiple data generators concurrently and publishes events
to their respective Kafka topics.
"""

from __future__ import annotations

import asyncio
import json
import signal
import sys
import time
from typing import Any

import structlog
from kafka import KafkaProducer
from kafka.errors import KafkaError

from producer.config import config
from producer.generators import ClickstreamGenerator, EcommerceGenerator, IoTGenerator
from producer.schemas.events import BaseEvent

logger = structlog.get_logger(__name__)


class DataStreamProducer:
    """Multi-source Kafka producer that generates and publishes events.

    Manages multiple data generators and publishes their events to
    corresponding Kafka topics with serialization and error handling.
    """

    def __init__(self) -> None:
        self.running = False
        self.producer: KafkaProducer | None = None
        self.metrics: dict[str, int] = {
            "ecommerce_sent": 0,
            "clickstream_sent": 0,
            "iot_sent": 0,
            "errors": 0,
        }

        # Initialize generators
        self.ecommerce_gen = EcommerceGenerator(num_users=1000)
        self.clickstream_gen = ClickstreamGenerator(num_users=2000)
        self.iot_gen = IoTGenerator(num_devices=200)

    def _create_producer(self) -> KafkaProducer:
        """Create and configure the Kafka producer instance."""
        return KafkaProducer(
            bootstrap_servers=config.kafka_bootstrap_servers.split(","),
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=3,
            batch_size=16384,
            linger_ms=10,
            compression_type="snappy",
            max_in_flight_requests_per_connection=5,
        )

    def _on_send_success(self, record_metadata: Any) -> None:
        """Callback for successful message delivery."""
        logger.debug(
            "message_delivered",
            topic=record_metadata.topic,
            partition=record_metadata.partition,
            offset=record_metadata.offset,
        )

    def _on_send_error(self, exc: KafkaError) -> None:
        """Callback for failed message delivery."""
        self.metrics["errors"] += 1
        logger.error("message_delivery_failed", error=str(exc))

    def _publish_event(self, topic: str, event: BaseEvent, key: str | None = None) -> None:
        """Publish a single event to a Kafka topic.

        Args:
            topic: Target Kafka topic.
            event: Validated Pydantic event to serialize and send.
            key: Optional partition key for ordering.
        """
        if self.producer is None:
            return

        try:
            future = self.producer.send(
                topic=topic,
                value=event.model_dump(),
                key=key,
            )
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error)
        except KafkaError as e:
            self.metrics["errors"] += 1
            logger.error("publish_failed", topic=topic, error=str(e))

    def _produce_ecommerce_batch(self) -> int:
        """Generate and publish a batch of e-commerce events."""
        events = self.ecommerce_gen.generate_batch(config.producer_batch_size)
        for event in events:
            self._publish_event(config.topic_ecommerce, event, key=event.user_id)
        self.metrics["ecommerce_sent"] += len(events)
        return len(events)

    def _produce_clickstream_batch(self) -> int:
        """Generate and publish a batch of clickstream events."""
        events = self.clickstream_gen.generate_batch(config.producer_batch_size)
        for event in events:
            self._publish_event(config.topic_clickstream, event, key=event.session_id)
        self.metrics["clickstream_sent"] += len(events)
        return len(events)

    def _produce_iot_batch(self) -> int:
        """Generate and publish a batch of IoT events."""
        events = self.iot_gen.generate_batch(config.producer_batch_size)
        for event in events:
            self._publish_event(config.topic_iot, event, key=event.device_id)
        self.metrics["iot_sent"] += len(events)
        return len(events)

    def _log_metrics(self) -> None:
        """Log current production metrics."""
        total = sum(v for k, v in self.metrics.items() if k != "errors")
        logger.info(
            "producer_metrics",
            total_sent=total,
            ecommerce=self.metrics["ecommerce_sent"],
            clickstream=self.metrics["clickstream_sent"],
            iot=self.metrics["iot_sent"],
            errors=self.metrics["errors"],
        )

    def start(self) -> None:
        """Start the producer loop.

        Continuously generates events from all sources and publishes
        them to Kafka at the configured rate. Handles graceful shutdown.
        """
        logger.info("starting_producer", bootstrap_servers=config.kafka_bootstrap_servers)

        try:
            self.producer = self._create_producer()
        except KafkaError as e:
            logger.error("producer_connection_failed", error=str(e))
            sys.exit(1)

        self.running = True
        signal.signal(signal.SIGINT, lambda *_: self.stop())
        signal.signal(signal.SIGTERM, lambda *_: self.stop())

        interval = 1.0 / (config.producer_rate / config.producer_batch_size)
        log_interval = 10
        last_log = time.time()

        logger.info("producer_started", rate=config.producer_rate, batch_size=config.producer_batch_size)

        while self.running:
            try:
                self._produce_ecommerce_batch()
                self._produce_clickstream_batch()
                self._produce_iot_batch()

                if self.producer:
                    self.producer.flush(timeout=5)

                if time.time() - last_log >= log_interval:
                    self._log_metrics()
                    last_log = time.time()

                time.sleep(interval)

            except KeyboardInterrupt:
                self.stop()
            except Exception as e:
                self.metrics["errors"] += 1
                logger.error("producer_error", error=str(e))
                time.sleep(1)

    def stop(self) -> None:
        """Gracefully stop the producer."""
        logger.info("stopping_producer")
        self.running = False
        if self.producer:
            self.producer.flush(timeout=10)
            self.producer.close(timeout=10)
        self._log_metrics()
        logger.info("producer_stopped")


def main() -> None:
    """Entry point for the producer module."""
    producer = DataStreamProducer()
    producer.start()


if __name__ == "__main__":
    main()
