"""Tests for event processors."""

from __future__ import annotations

import time

import pytest

from consumer.processors.aggregator import Aggregator, WindowMetrics
from consumer.processors.enricher import Enricher


class TestWindowMetrics:
    """Tests for the WindowMetrics dataclass."""

    def test_initial_state(self) -> None:
        """Should start with zero count."""
        metrics = WindowMetrics()
        assert metrics.count == 0
        assert metrics.avg_value == 0.0

    def test_update(self) -> None:
        """Should correctly update running stats."""
        metrics = WindowMetrics()
        metrics.update(10.0)
        metrics.update(20.0)
        metrics.update(30.0)
        assert metrics.count == 3
        assert metrics.sum_value == 60.0
        assert metrics.avg_value == 20.0
        assert metrics.min_value == 10.0
        assert metrics.max_value == 30.0

    def test_to_dict(self) -> None:
        """Should serialize correctly."""
        metrics = WindowMetrics()
        metrics.update(5.0)
        result = metrics.to_dict()
        assert "count" in result
        assert "sum" in result
        assert "avg" in result
        assert result["count"] == 1


class TestAggregator:
    """Tests for the Aggregator processor."""

    def setup_method(self) -> None:
        self.aggregator = Aggregator(window_size=60, slide_interval=1)

    def test_process_ecommerce_event(self) -> None:
        """Should aggregate e-commerce events."""
        event = {
            "event_type": "ecommerce",
            "action": "purchase",
            "product_category": "Electronics",
            "country": "US",
            "price": 99.99,
            "quantity": 2,
        }
        self.aggregator.process_event(event)
        metrics = self.aggregator.get_current_metrics()
        assert "ecommerce_action" in metrics
        assert "purchase" in metrics["ecommerce_action"]

    def test_process_iot_event(self) -> None:
        """Should aggregate IoT events."""
        event = {
            "event_type": "iot",
            "sensor_type": "temperature",
            "location": "Factory A",
            "value": 22.5,
            "is_alert": False,
        }
        self.aggregator.process_event(event)
        metrics = self.aggregator.get_current_metrics()
        assert "iot_sensor" in metrics

    def test_emit_on_interval(self) -> None:
        """Should emit aggregations after slide interval."""
        self.aggregator.last_emit_time = time.time() - 2
        event = {"event_type": "ecommerce", "action": "view", "product_category": "Books",
                 "country": "US", "price": 15.0, "quantity": 1}
        result = self.aggregator.process_event(event)
        assert result is not None
        assert len(result) > 0


class TestEnricher:
    """Tests for the Enricher processor."""

    def setup_method(self) -> None:
        self.enricher = Enricher()

    def test_enrich_ecommerce(self) -> None:
        """Should add geo and segment enrichments."""
        event = {
            "event_type": "ecommerce",
            "country": "US",
            "price": 199.99,
            "quantity": 1,
            "action": "purchase",
            "device_type": "mobile",
        }
        enriched = self.enricher.enrich(event)
        assert "geo_region" in enriched
        assert enriched["geo_region"] == "North America"
        assert "user_segment" in enriched
        assert "total_value" in enriched

    def test_enrich_clickstream(self) -> None:
        """Should add page type and engagement enrichments."""
        event = {
            "event_type": "clickstream",
            "page_url": "https://store.example.com/products/123",
            "duration_ms": 12000,
            "action": "page_view",
            "is_mobile": False,
        }
        enriched = self.enricher.enrich(event)
        assert enriched["page_type"] == "product_detail"
        assert enriched["engagement_level"] == "medium"

    def test_enrich_iot(self) -> None:
        """Should add battery and firmware enrichments."""
        event = {
            "event_type": "iot",
            "battery_level": 15.0,
            "firmware_version": "1.0.0",
            "sensor_type": "temperature",
            "value": 25.0,
        }
        enriched = self.enricher.enrich(event)
        assert enriched["battery_status"] == "low"
        assert enriched["needs_update"] is True

    def test_processing_hash(self) -> None:
        """Should compute event hash."""
        event = {"event_type": "ecommerce", "event_id": "test-123",
                 "timestamp": "2024-01-01", "country": "US", "price": 10.0,
                 "quantity": 1, "action": "view", "device_type": "desktop"}
        enriched = self.enricher.enrich(event)
        assert "event_hash" in enriched
        assert len(enriched["event_hash"]) == 16

    def test_stats_tracking(self) -> None:
        """Should track enrichment statistics."""
        event = {"event_type": "iot", "battery_level": 80, "firmware_version": "2.0.0",
                 "sensor_type": "humidity", "value": 55.0}
        self.enricher.enrich(event)
        stats = self.enricher.get_stats()
        assert stats["enriched_count"] == 1
