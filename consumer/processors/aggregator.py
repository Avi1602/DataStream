"""Real-time event aggregation with sliding windows."""

from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


@dataclass
class WindowMetrics:
    """Aggregated metrics for a time window."""

    count: int = 0
    sum_value: float = 0.0
    min_value: float = float("inf")
    max_value: float = float("-inf")
    values: list[float] = field(default_factory=list)

    @property
    def avg_value(self) -> float:
        """Calculate average value in the window."""
        return self.sum_value / self.count if self.count > 0 else 0.0

    def update(self, value: float) -> None:
        """Add a new value to the window metrics."""
        self.count += 1
        self.sum_value += value
        self.min_value = min(self.min_value, value)
        self.max_value = max(self.max_value, value)
        self.values.append(value)

    def to_dict(self) -> dict[str, Any]:
        """Convert metrics to a dictionary."""
        return {
            "count": self.count,
            "sum": round(self.sum_value, 2),
            "avg": round(self.avg_value, 2),
            "min": round(self.min_value, 2) if self.min_value != float("inf") else 0.0,
            "max": round(self.max_value, 2) if self.max_value != float("-inf") else 0.0,
        }


class Aggregator:
    """Sliding window aggregator for real-time event streams.

    Maintains time-based windows and computes running aggregations
    across multiple grouping dimensions (source, category, device, etc.).

    Args:
        window_size: Window duration in seconds.
        slide_interval: How often to emit aggregations in seconds.
    """

    def __init__(self, window_size: int = 60, slide_interval: int = 10) -> None:
        self.window_size = window_size
        self.slide_interval = slide_interval

        # Nested windows: dimension -> key -> WindowMetrics
        self.windows: dict[str, dict[str, WindowMetrics]] = defaultdict(
            lambda: defaultdict(WindowMetrics)
        )
        self.event_buffer: list[dict[str, Any]] = []
        self.last_emit_time = time.time()
        self.total_processed = 0

    def process_event(self, event: dict[str, Any]) -> list[dict[str, Any]] | None:
        """Process a single event and update aggregation windows.

        Args:
            event: Deserialized event dictionary.

        Returns:
            List of aggregation results if window has elapsed, else None.
        """
        self.total_processed += 1
        event_type = event.get("event_type", "unknown")

        # Update source-level aggregation
        self.windows["source"][event_type].update(1.0)

        # Type-specific aggregations
        if event_type == "ecommerce":
            self._aggregate_ecommerce(event)
        elif event_type == "clickstream":
            self._aggregate_clickstream(event)
        elif event_type == "iot":
            self._aggregate_iot(event)

        self.event_buffer.append(event)
        self._evict_old_events()

        # Emit aggregations at slide interval
        now = time.time()
        if now - self.last_emit_time >= self.slide_interval:
            self.last_emit_time = now
            return self._emit_aggregations()

        return None

    def _aggregate_ecommerce(self, event: dict[str, Any]) -> None:
        """Aggregate e-commerce specific metrics."""
        action = event.get("action", "unknown")
        category = event.get("product_category", "unknown")
        country = event.get("country", "unknown")
        price = event.get("price", 0.0)

        self.windows["ecommerce_action"][action].update(price)
        self.windows["ecommerce_category"][category].update(price)
        self.windows["ecommerce_country"][country].update(price)

        if action == "purchase":
            total = price * event.get("quantity", 1)
            self.windows["revenue"]["total"].update(total)

    def _aggregate_clickstream(self, event: dict[str, Any]) -> None:
        """Aggregate clickstream specific metrics."""
        action = event.get("action", "unknown")
        browser = event.get("browser", "unknown")
        duration = event.get("duration_ms", 0)

        self.windows["click_action"][action].update(1.0)
        self.windows["click_browser"][browser].update(1.0)
        self.windows["page_duration"][event.get("page_url", "/")].update(duration)

    def _aggregate_iot(self, event: dict[str, Any]) -> None:
        """Aggregate IoT specific metrics."""
        sensor_type = event.get("sensor_type", "unknown")
        location = event.get("location", "unknown")
        value = event.get("value", 0.0)

        self.windows["iot_sensor"][sensor_type].update(value)
        self.windows["iot_location"][location].update(value)

        if event.get("is_alert", False):
            self.windows["iot_alerts"][sensor_type].update(1.0)

    def _evict_old_events(self) -> None:
        """Remove events outside the current window."""
        cutoff = time.time() - self.window_size
        self.event_buffer = [
            e for e in self.event_buffer
            if e.get("timestamp", 0) > cutoff or isinstance(e.get("timestamp"), str)
        ]

    def _emit_aggregations(self) -> list[dict[str, Any]]:
        """Emit current window aggregations and reset."""
        results = []
        for dimension, keys in self.windows.items():
            for key, metrics in keys.items():
                if metrics.count > 0:
                    results.append({
                        "dimension": dimension,
                        "key": key,
                        "window_size": self.window_size,
                        "timestamp": time.time(),
                        **metrics.to_dict(),
                    })

        logger.info(
            "aggregation_emitted",
            dimensions=len(self.windows),
            results=len(results),
            total_processed=self.total_processed,
        )

        # Reset windows for next interval
        self.windows = defaultdict(lambda: defaultdict(WindowMetrics))
        return results

    def get_current_metrics(self) -> dict[str, Any]:
        """Get current aggregation state without resetting."""
        return {
            dimension: {key: metrics.to_dict() for key, metrics in keys.items()}
            for dimension, keys in self.windows.items()
        }
