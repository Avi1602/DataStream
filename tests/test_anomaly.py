"""Tests for the anomaly detection module."""

from __future__ import annotations

import pytest

from consumer.processors.anomaly import AnomalyDetector, StreamingStats, Anomaly


class TestStreamingStats:
    """Tests for Welford's online statistics algorithm."""

    def test_initial_state(self) -> None:
        """Should start with zero count and mean."""
        stats = StreamingStats()
        assert stats.count == 0
        assert stats.mean == 0.0
        assert stats.variance == 0.0

    def test_single_value(self) -> None:
        """Should handle a single value."""
        stats = StreamingStats()
        stats.update(10.0)
        assert stats.count == 1
        assert stats.mean == 10.0

    def test_mean_calculation(self) -> None:
        """Should compute correct running mean."""
        stats = StreamingStats()
        for v in [10.0, 20.0, 30.0]:
            stats.update(v)
        assert stats.count == 3
        assert abs(stats.mean - 20.0) < 1e-10

    def test_variance_calculation(self) -> None:
        """Should compute correct variance."""
        stats = StreamingStats()
        values = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
        for v in values:
            stats.update(v)
        expected_mean = sum(values) / len(values)
        assert abs(stats.mean - expected_mean) < 1e-10
        assert stats.std_dev > 0

    def test_std_dev_positive(self) -> None:
        """Standard deviation should be non-negative."""
        stats = StreamingStats()
        for v in [1.0, 2.0, 3.0, 4.0, 5.0]:
            stats.update(v)
        assert stats.std_dev >= 0


class TestAnomalyDetector:
    """Tests for the Z-score anomaly detector."""

    def setup_method(self) -> None:
        self.detector = AnomalyDetector(threshold=3.0, min_samples=10)

    def _feed_normal_data(self, n: int = 50) -> None:
        """Feed normal data to warm up the detector."""
        import random
        random.seed(42)
        for _ in range(n):
            event = {
                "event_type": "iot",
                "sensor_type": "temperature",
                "device_id": "dev_001",
                "value": random.gauss(22.0, 2.0),
            }
            self.detector.check(event)

    def test_no_anomaly_on_insufficient_data(self) -> None:
        """Should not detect anomalies before min_samples."""
        event = {
            "event_type": "iot",
            "sensor_type": "temperature",
            "device_id": "dev_001",
            "value": 100.0,
        }
        result = self.detector.check(event)
        assert result is None

    def test_detects_anomaly(self) -> None:
        """Should detect clear anomalies after warmup."""
        self._feed_normal_data(50)

        anomalous_event = {
            "event_type": "iot",
            "sensor_type": "temperature",
            "device_id": "dev_001",
            "value": 100.0,  # Way outside normal range
        }
        result = self.detector.check(anomalous_event)
        assert result is not None
        assert isinstance(result, Anomaly)
        assert abs(result.z_score) >= 3.0

    def test_normal_value_not_flagged(self) -> None:
        """Should not flag normal values."""
        self._feed_normal_data(50)

        normal_event = {
            "event_type": "iot",
            "sensor_type": "temperature",
            "device_id": "dev_001",
            "value": 22.5,
        }
        result = self.detector.check(normal_event)
        assert result is None

    def test_severity_levels(self) -> None:
        """Should assign correct severity based on z-score."""
        assert self.detector._get_severity(3.5) == "low"
        assert self.detector._get_severity(4.5) == "medium"
        assert self.detector._get_severity(5.5) == "high"
        assert self.detector._get_severity(6.5) == "critical"

    def test_stats_summary(self) -> None:
        """Should return a valid stats summary."""
        self._feed_normal_data(20)
        summary = self.detector.get_stats_summary()
        assert "total_checked" in summary
        assert "total_anomalies" in summary
        assert "anomaly_rate" in summary
        assert summary["total_checked"] == 20

    def test_metric_key_extraction(self) -> None:
        """Should extract correct metric keys per event type."""
        ecom_event = {"event_type": "ecommerce", "action": "purchase", "price": 99.0}
        key, value = self.detector._get_metric_key(ecom_event)
        assert "ecommerce.purchase.price" == key
        assert value == 99.0

        iot_event = {"event_type": "iot", "sensor_type": "temperature", "device_id": "d1", "value": 25.0}
        key, value = self.detector._get_metric_key(iot_event)
        assert key == "iot.temperature.d1"
        assert value == 25.0

    def test_anomaly_to_dict(self) -> None:
        """Should serialize anomaly to dict."""
        self._feed_normal_data(50)
        anomalous_event = {
            "event_type": "iot",
            "sensor_type": "temperature",
            "device_id": "dev_001",
            "value": 200.0,
        }
        result = self.detector.check(anomalous_event)
        assert result is not None
        d = result.to_dict()
        assert "timestamp" in d
        assert "z_score" in d
        assert "severity" in d
