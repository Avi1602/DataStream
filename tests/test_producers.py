"""Tests for event producers and generators."""

from __future__ import annotations

import pytest

from producer.generators.ecommerce import EcommerceGenerator
from producer.generators.clickstream import ClickstreamGenerator
from producer.generators.iot import IoTGenerator
from producer.schemas.events import EcommerceEvent, ClickstreamEvent, IoTEvent


class TestEcommerceGenerator:
    """Tests for the e-commerce event generator."""

    def setup_method(self) -> None:
        self.generator = EcommerceGenerator(num_users=100)

    def test_generate_single_event(self) -> None:
        """Should generate a valid e-commerce event."""
        event = self.generator.generate()
        assert isinstance(event, EcommerceEvent)
        assert event.event_type == "ecommerce"
        assert event.source == "ecommerce-store"

    def test_event_has_required_fields(self) -> None:
        """Should include all required fields."""
        event = self.generator.generate()
        assert event.user_id.startswith("user_")
        assert event.product_id.startswith("prod_")
        assert event.price >= 0
        assert event.quantity >= 1
        assert event.event_id is not None

    def test_generate_batch(self) -> None:
        """Should generate correct batch size."""
        batch = self.generator.generate_batch(size=25)
        assert len(batch) == 25
        assert all(isinstance(e, EcommerceEvent) for e in batch)

    def test_action_is_valid(self) -> None:
        """Should only generate valid actions."""
        valid_actions = {"view", "add_to_cart", "purchase", "remove_from_cart", "wishlist", "refund"}
        for _ in range(100):
            event = self.generator.generate()
            assert event.action in valid_actions

    def test_purchase_has_payment_method(self) -> None:
        """Purchase events should have a payment method."""
        for _ in range(200):
            event = self.generator.generate()
            if event.action == "purchase":
                assert event.payment_method is not None


class TestClickstreamGenerator:
    """Tests for the clickstream event generator."""

    def setup_method(self) -> None:
        self.generator = ClickstreamGenerator(num_users=100)

    def test_generate_single_event(self) -> None:
        """Should generate a valid clickstream event."""
        event = self.generator.generate()
        assert isinstance(event, ClickstreamEvent)
        assert event.event_type == "clickstream"
        assert event.source == "web-analytics"

    def test_page_url_format(self) -> None:
        """Page URL should be properly formatted."""
        event = self.generator.generate()
        assert event.page_url.startswith("https://store.example.com")

    def test_duration_non_negative(self) -> None:
        """Duration should never be negative."""
        for _ in range(100):
            event = self.generator.generate()
            assert event.duration_ms >= 0

    def test_generate_batch(self) -> None:
        """Should generate correct batch size."""
        batch = self.generator.generate_batch(size=30)
        assert len(batch) == 30


class TestIoTGenerator:
    """Tests for the IoT sensor event generator."""

    def setup_method(self) -> None:
        self.generator = IoTGenerator(num_devices=50)

    def test_generate_single_event(self) -> None:
        """Should generate a valid IoT event."""
        event = self.generator.generate()
        assert isinstance(event, IoTEvent)
        assert event.event_type == "iot"
        assert event.source == "iot-gateway"

    def test_sensor_types_valid(self) -> None:
        """Sensor type should be from known types."""
        valid_types = {"temperature", "humidity", "pressure", "vibration", "co2", "noise"}
        for _ in range(100):
            event = self.generator.generate()
            assert event.sensor_type in valid_types

    def test_coordinates_valid(self) -> None:
        """Latitude and longitude should be in valid ranges."""
        for _ in range(100):
            event = self.generator.generate()
            assert -90 <= event.latitude <= 90
            assert -180 <= event.longitude <= 180

    def test_battery_level_valid(self) -> None:
        """Battery level should be between 0 and 100."""
        for _ in range(100):
            event = self.generator.generate()
            assert 0 <= event.battery_level <= 100

    def test_generate_batch(self) -> None:
        """Should generate correct batch size."""
        batch = self.generator.generate_batch(size=40)
        assert len(batch) == 40
