"""Kafka consumer - Main entry point for event processing.

Consumes events from Kafka topics, processes them through
the enrichment/aggregation/anomaly pipeline, and routes
results to appropriate sinks.
"""

from __future__ import annotations

import json
import signal
import sys
import time
from typing import Any

import structlog
from kafka import KafkaConsumer
from kafka.errors import KafkaError

from consumer.config import config
from consumer.processors.aggregator import Aggregator
from consumer.processors.anomaly import AnomalyDetector
from consumer.processors.enricher import Enricher
from consumer.sinks.elasticsearch import ElasticsearchSink
from consumer.sinks.file import FileSink
from consumer.sinks.postgres import PostgresSink

logger = structlog.get_logger(__name__)


class DataStreamConsumer:
    """Multi-sink Kafka consumer with processing pipeline.

    Consumes events from multiple topics, runs them through
    enrichment, aggregation, and anomaly detection processors,
    then routes results to PostgreSQL, Elasticsearch, and file sinks.
    """

    def __init__(self) -> None:
        self.running = False
        self.consumer: KafkaConsumer | None = None

        # Processors
        self.enricher = Enricher()
        self.aggregator = Aggregator(
            window_size=config.aggregation_window,
            slide_interval=10,
        )
        self.anomaly_detector = AnomalyDetector(
            threshold=config.anomaly_threshold,
            min_samples=30,
        )

        # Sinks
        self.pg_sink = PostgresSink(
            host=config.postgres_host,
            port=config.postgres_port,
            database=config.postgres_db,
            user=config.postgres_user,
            password=config.postgres_password,
        )
        self.es_sink = ElasticsearchSink(url=config.elasticsearch_url)
        self.file_sink = FileSink(output_dir=config.output_dir, format="parquet")

        # Metrics
        self.metrics: dict[str, int] = {
            "total_consumed": 0,
            "total_processed": 0,
            "anomalies_detected": 0,
            "processing_errors": 0,
        }

    def _create_consumer(self) -> KafkaConsumer:
        """Create and configure the Kafka consumer."""
        return KafkaConsumer(
            config.topic_ecommerce,
            config.topic_clickstream,
            config.topic_iot,
            bootstrap_servers=config.kafka_bootstrap_servers.split(","),
            group_id=config.consumer_group_id,
            auto_offset_reset=config.consumer_auto_offset_reset,
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            max_poll_records=500,
            session_timeout_ms=30000,
        )

    def _process_message(self, message: Any) -> None:
        """Process a single consumed message through the pipeline.

        Args:
            message: Kafka consumer record.
        """
        try:
            event = message.value
            self.metrics["total_consumed"] += 1

            # Step 1: Enrich the event
            enriched = self.enricher.enrich(event)

            # Step 2: Run aggregation
            agg_results = self.aggregator.process_event(enriched)
            if agg_results:
                for agg in agg_results:
                    self.pg_sink.write_aggregation(agg)

            # Step 3: Check for anomalies
            anomaly = self.anomaly_detector.check(enriched)
            if anomaly:
                self.metrics["anomalies_detected"] += 1
                self.es_sink.write_anomaly(anomaly.to_dict())

            # Step 4: Write to sinks
            self.pg_sink.write_event(enriched)
            self.file_sink.write(enriched)

            self.metrics["total_processed"] += 1

        except Exception as e:
            self.metrics["processing_errors"] += 1
            logger.error(
                "message_processing_failed",
                error=str(e),
                topic=message.topic,
                partition=message.partition,
                offset=message.offset,
            )

    def _connect_sinks(self) -> None:
        """Initialize connections to all sinks."""
        logger.info("connecting_sinks")
        self.pg_sink.connect()
        self.es_sink.connect()

    def _log_metrics(self) -> None:
        """Log current consumer metrics."""
        logger.info(
            "consumer_metrics",
            **self.metrics,
            enricher=self.enricher.get_stats(),
            anomaly_stats=self.anomaly_detector.get_stats_summary(),
        )

    def start(self) -> None:
        """Start the consumer processing loop.

        Connects to Kafka and all sinks, then continuously polls
        for messages and processes them. Handles graceful shutdown.
        """
        logger.info("starting_consumer", topics=[config.topic_ecommerce, config.topic_clickstream, config.topic_iot])

        try:
            self.consumer = self._create_consumer()
        except KafkaError as e:
            logger.error("consumer_connection_failed", error=str(e))
            sys.exit(1)

        self._connect_sinks()
        self.running = True

        signal.signal(signal.SIGINT, lambda *_: self.stop())
        signal.signal(signal.SIGTERM, lambda *_: self.stop())

        log_interval = 15
        last_log = time.time()

        logger.info("consumer_started", group_id=config.consumer_group_id)

        while self.running:
            try:
                messages = self.consumer.poll(timeout_ms=1000, max_records=500)

                for topic_partition, records in messages.items():
                    for message in records:
                        self._process_message(message)

                if time.time() - last_log >= log_interval:
                    self._log_metrics()
                    last_log = time.time()

            except KeyboardInterrupt:
                self.stop()
            except Exception as e:
                self.metrics["processing_errors"] += 1
                logger.error("consumer_loop_error", error=str(e))
                time.sleep(1)

    def stop(self) -> None:
        """Gracefully stop the consumer and flush all sinks."""
        logger.info("stopping_consumer")
        self.running = False

        # Flush all sinks
        self.pg_sink.close()
        self.es_sink.close()
        self.file_sink.close()

        if self.consumer:
            self.consumer.close()

        self._log_metrics()
        logger.info("consumer_stopped")


def main() -> None:
    """Entry point for the consumer module."""
    consumer = DataStreamConsumer()
    consumer.start()


if __name__ == "__main__":
    main()
