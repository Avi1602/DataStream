"""Z-score based anomaly detection for streaming data."""

from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


@dataclass
class StreamingStats:
    """Online statistics calculator using Welford's algorithm.

    Computes mean and variance incrementally without storing
    all values, suitable for unbounded streams.
    """

    count: int = 0
    mean: float = 0.0
    m2: float = 0.0

    @property
    def variance(self) -> float:
        """Population variance."""
        return self.m2 / self.count if self.count > 1 else 0.0

    @property
    def std_dev(self) -> float:
        """Population standard deviation."""
        return math.sqrt(self.variance)

    def update(self, value: float) -> None:
        """Update statistics with a new value using Welford's method.

        Args:
            value: New observation to incorporate.
        """
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2


@dataclass
class Anomaly:
    """Detected anomaly record."""

    timestamp: float
    source: str
    metric_key: str
    value: float
    z_score: float
    mean: float
    std_dev: float
    severity: str  # low, medium, high, critical
    event_data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize anomaly to dictionary."""
        return {
            "timestamp": self.timestamp,
            "source": self.source,
            "metric_key": self.metric_key,
            "value": round(self.value, 4),
            "z_score": round(self.z_score, 4),
            "mean": round(self.mean, 4),
            "std_dev": round(self.std_dev, 4),
            "severity": self.severity,
            "event_data": self.event_data,
        }


class AnomalyDetector:
    """Statistical anomaly detector using Z-score method.

    Maintains per-metric streaming statistics and flags values
    that deviate significantly from the running mean.

    Args:
        threshold: Z-score threshold for anomaly classification.
        min_samples: Minimum samples before detection activates.
        window_size: Recent anomalies window for rate limiting.
    """

    SEVERITY_LEVELS = {
        3.0: "low",
        4.0: "medium",
        5.0: "high",
        6.0: "critical",
    }

    def __init__(
        self,
        threshold: float = 3.0,
        min_samples: int = 30,
        window_size: int = 100,
    ) -> None:
        self.threshold = threshold
        self.min_samples = min_samples
        self.stats: dict[str, StreamingStats] = {}
        self.recent_anomalies: deque[Anomaly] = deque(maxlen=window_size)
        self.anomaly_count = 0
        self.total_checked = 0

    def _get_severity(self, z_score: float) -> str:
        """Determine anomaly severity based on Z-score magnitude."""
        abs_z = abs(z_score)
        severity = "low"
        for threshold, level in sorted(self.SEVERITY_LEVELS.items()):
            if abs_z >= threshold:
                severity = level
        return severity

    def _get_metric_key(self, event: dict[str, Any]) -> tuple[str, float]:
        """Extract the metric key and value from an event.

        Returns:
            Tuple of (metric_key, metric_value).
        """
        event_type = event.get("event_type", "unknown")

        if event_type == "ecommerce":
            return f"ecommerce.{event.get('action', 'unknown')}.price", event.get("price", 0.0)
        elif event_type == "iot":
            sensor = event.get("sensor_type", "unknown")
            device = event.get("device_id", "unknown")
            return f"iot.{sensor}.{device}", event.get("value", 0.0)
        elif event_type == "clickstream":
            return f"clickstream.duration", event.get("duration_ms", 0.0)
        else:
            return f"unknown.{event_type}", 0.0

    def check(self, event: dict[str, Any]) -> Anomaly | None:
        """Check if an event contains an anomalous value.

        Args:
            event: Deserialized event dictionary.

        Returns:
            Anomaly object if detected, None otherwise.
        """
        self.total_checked += 1
        metric_key, value = self._get_metric_key(event)

        if metric_key not in self.stats:
            self.stats[metric_key] = StreamingStats()

        stats = self.stats[metric_key]
        stats.update(value)

        # Need minimum samples for reliable detection
        if stats.count < self.min_samples:
            return None

        # Avoid division by zero
        if stats.std_dev == 0:
            return None

        z_score = (value - stats.mean) / stats.std_dev

        if abs(z_score) >= self.threshold:
            anomaly = Anomaly(
                timestamp=time.time(),
                source=event.get("event_type", "unknown"),
                metric_key=metric_key,
                value=value,
                z_score=z_score,
                mean=stats.mean,
                std_dev=stats.std_dev,
                severity=self._get_severity(z_score),
                event_data={
                    k: v for k, v in event.items()
                    if k in ("event_id", "device_id", "user_id", "sensor_type", "action")
                },
            )

            self.recent_anomalies.append(anomaly)
            self.anomaly_count += 1

            logger.warning(
                "anomaly_detected",
                metric=metric_key,
                value=round(value, 2),
                z_score=round(z_score, 2),
                severity=anomaly.severity,
            )

            return anomaly

        return None

    def get_stats_summary(self) -> dict[str, Any]:
        """Get summary of all tracked metric statistics."""
        return {
            "total_checked": self.total_checked,
            "total_anomalies": self.anomaly_count,
            "anomaly_rate": round(self.anomaly_count / max(1, self.total_checked) * 100, 4),
            "metrics_tracked": len(self.stats),
            "recent_anomalies": [a.to_dict() for a in list(self.recent_anomalies)[-10:]],
        }

    def get_metric_stats(self, metric_key: str) -> dict[str, float] | None:
        """Get statistics for a specific metric."""
        if metric_key not in self.stats:
            return None
        s = self.stats[metric_key]
        return {
            "count": s.count,
            "mean": round(s.mean, 4),
            "std_dev": round(s.std_dev, 4),
            "variance": round(s.variance, 4),
        }
