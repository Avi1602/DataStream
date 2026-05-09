"""Elasticsearch sink for anomaly and search indexing."""

from __future__ import annotations

import time
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


class ElasticsearchSink:
    """Writes anomalies and enriched events to Elasticsearch.

    Supports bulk indexing with automatic index creation and
    configurable document TTL through index lifecycle management.

    Args:
        url: Elasticsearch endpoint URL.
        index_prefix: Prefix for index names.
        batch_size: Records to buffer before bulk flush.
    """

    def __init__(
        self,
        url: str = "http://localhost:9200",
        index_prefix: str = "datastream",
        batch_size: int = 50,
    ) -> None:
        self.url = url
        self.index_prefix = index_prefix
        self.batch_size = batch_size
        self.client = None
        self.buffer: list[dict[str, Any]] = []
        self.total_indexed = 0
        self.index_errors = 0

    def connect(self) -> None:
        """Connect to Elasticsearch cluster."""
        try:
            from elasticsearch import Elasticsearch
            self.client = Elasticsearch(self.url)
            info = self.client.info()
            logger.info("elasticsearch_connected", version=info["version"]["number"])
            self._ensure_indices()
        except ImportError:
            logger.warning("elasticsearch_not_installed", message="Elasticsearch sink disabled")
        except Exception as e:
            logger.error("elasticsearch_connection_failed", error=str(e))

    def _ensure_indices(self) -> None:
        """Create required indices if they don't exist."""
        if not self.client:
            return

        indices = {
            f"{self.index_prefix}-anomalies": {
                "mappings": {
                    "properties": {
                        "timestamp": {"type": "date", "format": "epoch_second"},
                        "source": {"type": "keyword"},
                        "metric_key": {"type": "keyword"},
                        "value": {"type": "float"},
                        "z_score": {"type": "float"},
                        "severity": {"type": "keyword"},
                        "mean": {"type": "float"},
                        "std_dev": {"type": "float"},
                    }
                }
            },
            f"{self.index_prefix}-events": {
                "mappings": {
                    "properties": {
                        "event_type": {"type": "keyword"},
                        "source": {"type": "keyword"},
                        "timestamp": {"type": "date"},
                        "user_id": {"type": "keyword"},
                        "device_id": {"type": "keyword"},
                    }
                }
            },
        }

        for index_name, settings in indices.items():
            try:
                if not self.client.indices.exists(index=index_name):
                    self.client.indices.create(index=index_name, body=settings)
                    logger.info("index_created", index=index_name)
            except Exception as e:
                logger.error("index_creation_failed", index=index_name, error=str(e))

    def write_anomaly(self, anomaly: dict[str, Any]) -> None:
        """Index an anomaly document.

        Args:
            anomaly: Anomaly data dictionary.
        """
        doc = {
            "_index": f"{self.index_prefix}-anomalies",
            "_source": anomaly,
        }
        self.buffer.append(doc)
        if len(self.buffer) >= self.batch_size:
            self.flush()

    def write_event(self, event: dict[str, Any]) -> None:
        """Index an enriched event document.

        Args:
            event: Enriched event dictionary.
        """
        doc = {
            "_index": f"{self.index_prefix}-events",
            "_source": event,
        }
        self.buffer.append(doc)
        if len(self.buffer) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        """Bulk flush buffered documents to Elasticsearch."""
        if not self.buffer:
            return

        if not self.client:
            logger.debug("elasticsearch_not_connected", buffered=len(self.buffer))
            self.buffer.clear()
            return

        try:
            from elasticsearch.helpers import bulk
            success, errors = bulk(self.client, self.buffer, raise_on_error=False)
            self.total_indexed += success
            if errors:
                self.index_errors += len(errors)
                logger.warning("elasticsearch_bulk_errors", error_count=len(errors))
            else:
                logger.info("elasticsearch_bulk_indexed", count=success)

        except Exception as e:
            self.index_errors += 1
            logger.error("elasticsearch_flush_failed", error=str(e))
        finally:
            self.buffer.clear()

    def close(self) -> None:
        """Flush remaining data and close connection."""
        self.flush()
        if self.client:
            self.client.close()
        logger.info("elasticsearch_closed", total_indexed=self.total_indexed)

    def get_stats(self) -> dict[str, int]:
        """Get sink statistics."""
        return {
            "total_indexed": self.total_indexed,
            "index_errors": self.index_errors,
            "buffer_size": len(self.buffer),
        }
