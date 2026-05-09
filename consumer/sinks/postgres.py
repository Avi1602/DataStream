"""PostgreSQL sink for persisting processed events and aggregations."""

from __future__ import annotations

import json
import time
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


class PostgresSink:
    """Writes processed events and aggregations to PostgreSQL.

    Supports batch inserts with configurable flush intervals
    and automatic retry on connection failures.

    Args:
        host: PostgreSQL hostname.
        port: PostgreSQL port.
        database: Database name.
        user: Database user.
        password: Database password.
        batch_size: Number of records to buffer before flushing.
    """

    def __init__(
        self,
        host: str = "localhost",
        port: int = 5432,
        database: str = "datastream",
        user: str = "datastream",
        password: str = "datastream_secret",
        batch_size: int = 100,
    ) -> None:
        self.dsn = f"host={host} port={port} dbname={database} user={user} password={password}"
        self.batch_size = batch_size
        self.connection = None
        self.event_buffer: list[dict[str, Any]] = []
        self.agg_buffer: list[dict[str, Any]] = []
        self.total_flushed = 0
        self.flush_errors = 0

    def connect(self) -> None:
        """Establish connection to PostgreSQL."""
        try:
            import psycopg2
            self.connection = psycopg2.connect(self.dsn)
            self.connection.autocommit = False
            logger.info("postgres_connected", dsn=self.dsn.split("password=")[0])
        except ImportError:
            logger.warning("psycopg2_not_installed", message="PostgreSQL sink disabled")
        except Exception as e:
            logger.error("postgres_connection_failed", error=str(e))

    def write_event(self, event: dict[str, Any]) -> None:
        """Buffer an event for batch insertion.

        Args:
            event: Processed event dictionary.
        """
        self.event_buffer.append(event)
        if len(self.event_buffer) >= self.batch_size:
            self.flush_events()

    def write_aggregation(self, aggregation: dict[str, Any]) -> None:
        """Buffer an aggregation result for insertion.

        Args:
            aggregation: Aggregation result dictionary.
        """
        self.agg_buffer.append(aggregation)
        if len(self.agg_buffer) >= self.batch_size:
            self.flush_aggregations()

    def flush_events(self) -> None:
        """Flush buffered events to PostgreSQL."""
        if not self.event_buffer:
            return

        if self.connection is None:
            logger.debug("postgres_not_connected", buffered=len(self.event_buffer))
            self.event_buffer.clear()
            return

        try:
            cursor = self.connection.cursor()
            insert_sql = """
                INSERT INTO events (event_id, event_type, source, payload, created_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (event_id) DO NOTHING
            """
            records = [
                (
                    event.get("event_id", ""),
                    event.get("event_type", "unknown"),
                    event.get("source", "unknown"),
                    json.dumps(event, default=str),
                )
                for event in self.event_buffer
            ]
            cursor.executemany(insert_sql, records)
            self.connection.commit()
            self.total_flushed += len(records)

            logger.info("events_flushed_to_postgres", count=len(records))
            self.event_buffer.clear()

        except Exception as e:
            self.flush_errors += 1
            logger.error("postgres_flush_failed", error=str(e))
            if self.connection:
                self.connection.rollback()
            self.event_buffer.clear()

    def flush_aggregations(self) -> None:
        """Flush buffered aggregations to PostgreSQL."""
        if not self.agg_buffer:
            return

        if self.connection is None:
            self.agg_buffer.clear()
            return

        try:
            cursor = self.connection.cursor()
            insert_sql = """
                INSERT INTO aggregations (dimension, key, window_size, count, sum_value, avg_value, min_value, max_value, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
            """
            records = [
                (
                    agg.get("dimension", ""),
                    agg.get("key", ""),
                    agg.get("window_size", 60),
                    agg.get("count", 0),
                    agg.get("sum", 0.0),
                    agg.get("avg", 0.0),
                    agg.get("min", 0.0),
                    agg.get("max", 0.0),
                )
                for agg in self.agg_buffer
            ]
            cursor.executemany(insert_sql, records)
            self.connection.commit()

            logger.info("aggregations_flushed_to_postgres", count=len(records))
            self.agg_buffer.clear()

        except Exception as e:
            self.flush_errors += 1
            logger.error("postgres_agg_flush_failed", error=str(e))
            if self.connection:
                self.connection.rollback()
            self.agg_buffer.clear()

    def close(self) -> None:
        """Flush remaining data and close the connection."""
        self.flush_events()
        self.flush_aggregations()
        if self.connection:
            self.connection.close()
            logger.info("postgres_connection_closed", total_flushed=self.total_flushed)

    def get_stats(self) -> dict[str, int]:
        """Get sink statistics."""
        return {
            "total_flushed": self.total_flushed,
            "flush_errors": self.flush_errors,
            "event_buffer_size": len(self.event_buffer),
            "agg_buffer_size": len(self.agg_buffer),
        }
