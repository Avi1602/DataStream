"""File/Parquet sink for data lake storage."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


class FileSink:
    """Writes processed events to Parquet and JSON files.

    Supports partitioned output by date and event type for
    efficient downstream Spark processing.

    Args:
        output_dir: Base directory for output files.
        format: Output format ('parquet' or 'json').
        partition_by: Fields to partition output by.
        batch_size: Records to buffer before writing.
    """

    def __init__(
        self,
        output_dir: str = "./data/output",
        format: str = "parquet",
        partition_by: list[str] | None = None,
        batch_size: int = 1000,
    ) -> None:
        self.output_dir = Path(output_dir)
        self.format = format
        self.partition_by = partition_by or ["event_type"]
        self.batch_size = batch_size
        self.buffer: list[dict[str, Any]] = []
        self.total_written = 0
        self.write_errors = 0
        self.files_created: list[str] = []

    def _ensure_directory(self, path: Path) -> None:
        """Create directory if it doesn't exist."""
        path.mkdir(parents=True, exist_ok=True)

    def _get_partition_path(self, event: dict[str, Any]) -> Path:
        """Generate partitioned file path from event fields."""
        parts = [self.output_dir]
        for field in self.partition_by:
            value = event.get(field, "unknown")
            parts.append(f"{field}={value}")

        # Date partition
        now = datetime.utcnow()
        parts.append(f"date={now.strftime('%Y-%m-%d')}")
        parts.append(f"hour={now.strftime('%H')}")

        return Path(*[str(p) for p in parts])

    def write(self, event: dict[str, Any]) -> None:
        """Buffer an event for batch writing.

        Args:
            event: Processed event dictionary.
        """
        self.buffer.append(event)
        if len(self.buffer) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        """Write buffered events to files."""
        if not self.buffer:
            return

        # Group by partition
        partitions: dict[str, list[dict[str, Any]]] = {}
        for event in self.buffer:
            partition_path = str(self._get_partition_path(event))
            if partition_path not in partitions:
                partitions[partition_path] = []
            partitions[partition_path].append(event)

        for partition_path, events in partitions.items():
            try:
                path = Path(partition_path)
                self._ensure_directory(path)

                timestamp = int(time.time() * 1000)

                if self.format == "parquet":
                    self._write_parquet(path, events, timestamp)
                else:
                    self._write_json(path, events, timestamp)

                self.total_written += len(events)

            except Exception as e:
                self.write_errors += 1
                logger.error(
                    "file_write_failed",
                    path=partition_path,
                    error=str(e),
                    event_count=len(events),
                )

        self.buffer.clear()

    def _write_parquet(self, path: Path, events: list[dict[str, Any]], timestamp: int) -> None:
        """Write events as a Parquet file."""
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq

            table = pa.Table.from_pylist(events)
            filepath = path / f"part-{timestamp}.parquet"
            pq.write_table(table, str(filepath), compression="snappy")
            self.files_created.append(str(filepath))
            logger.info("parquet_written", path=str(filepath), records=len(events))

        except ImportError:
            logger.warning("pyarrow_not_installed", message="Falling back to JSON")
            self._write_json(path, events, timestamp)

    def _write_json(self, path: Path, events: list[dict[str, Any]], timestamp: int) -> None:
        """Write events as a JSONL file."""
        filepath = path / f"part-{timestamp}.jsonl"
        with open(filepath, "w", encoding="utf-8") as f:
            for event in events:
                f.write(json.dumps(event, default=str) + "\n")

        self.files_created.append(str(filepath))
        logger.info("jsonl_written", path=str(filepath), records=len(events))

    def close(self) -> None:
        """Flush remaining data."""
        self.flush()
        logger.info(
            "file_sink_closed",
            total_written=self.total_written,
            files_created=len(self.files_created),
        )

    def get_stats(self) -> dict[str, Any]:
        """Get sink statistics."""
        return {
            "total_written": self.total_written,
            "write_errors": self.write_errors,
            "files_created": len(self.files_created),
            "buffer_size": len(self.buffer),
            "output_dir": str(self.output_dir),
        }
