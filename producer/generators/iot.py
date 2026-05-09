"""IoT sensor telemetry event generator."""

from __future__ import annotations

import math
import random
import time
from datetime import datetime

from producer.schemas.events import IoTEvent

SENSOR_CONFIGS: list[dict] = [
    {"type": "temperature", "unit": "°C", "base": 22.0, "variance": 5.0, "alert_high": 35.0, "alert_low": 5.0},
    {"type": "humidity", "unit": "%", "base": 55.0, "variance": 15.0, "alert_high": 85.0, "alert_low": 20.0},
    {"type": "pressure", "unit": "hPa", "base": 1013.0, "variance": 20.0, "alert_high": 1050.0, "alert_low": 980.0},
    {"type": "vibration", "unit": "mm/s", "base": 2.5, "variance": 1.5, "alert_high": 7.0, "alert_low": 0.0},
    {"type": "co2", "unit": "ppm", "base": 400.0, "variance": 100.0, "alert_high": 800.0, "alert_low": 200.0},
    {"type": "noise", "unit": "dB", "base": 45.0, "variance": 15.0, "alert_high": 80.0, "alert_low": 20.0},
]

LOCATIONS: list[dict[str, float | str]] = [
    {"name": "Factory Floor A", "lat": 37.7749, "lon": -122.4194},
    {"name": "Factory Floor B", "lat": 37.7750, "lon": -122.4180},
    {"name": "Warehouse North", "lat": 40.7128, "lon": -74.0060},
    {"name": "Warehouse South", "lat": 34.0522, "lon": -118.2437},
    {"name": "Data Center 1", "lat": 47.6062, "lon": -122.3321},
    {"name": "Data Center 2", "lat": 51.5074, "lon": -0.1278},
    {"name": "Office Building", "lat": 48.8566, "lon": 2.3522},
    {"name": "Server Room", "lat": 35.6762, "lon": 139.6503},
]

FIRMWARE_VERSIONS = ["1.0.0", "1.1.0", "1.2.0", "2.0.0", "2.1.0"]


class IoTGenerator:
    """Generates realistic IoT sensor telemetry events.

    Simulates sensor readings with sinusoidal patterns, random noise,
    occasional anomalies, and battery drain simulation.
    """

    def __init__(self, num_devices: int = 200) -> None:
        self.devices: list[dict] = []
        for i in range(num_devices):
            location = random.choice(LOCATIONS)
            sensor = random.choice(SENSOR_CONFIGS)
            self.devices.append({
                "device_id": f"iot_{sensor['type'][:4]}_{i:04d}",
                "sensor": sensor,
                "location": location,
                "battery": round(random.uniform(20.0, 100.0), 1),
                "firmware": random.choice(FIRMWARE_VERSIONS),
                "phase_offset": random.uniform(0, 2 * math.pi),
            })

    def _simulate_reading(self, device: dict) -> float:
        """Simulate a sensor reading with realistic patterns.

        Uses sinusoidal base pattern with gaussian noise and
        occasional anomalous spikes.
        """
        sensor = device["sensor"]
        base = sensor["base"]
        variance = sensor["variance"]

        # Sinusoidal daily pattern
        t = time.time()
        daily_cycle = math.sin(2 * math.pi * t / 86400 + device["phase_offset"])
        value = base + daily_cycle * (variance * 0.3)

        # Random gaussian noise
        value += random.gauss(0, variance * 0.1)

        # Occasional anomaly (2% chance)
        if random.random() < 0.02:
            spike_direction = random.choice([-1, 1])
            value += spike_direction * variance * random.uniform(2.0, 4.0)

        return round(value, 2)

    def _drain_battery(self, device: dict) -> float:
        """Simulate gradual battery drain."""
        drain = random.uniform(0.001, 0.01)
        device["battery"] = max(0.0, device["battery"] - drain)
        return round(device["battery"], 1)

    def generate(self) -> IoTEvent:
        """Generate a single IoT sensor event.

        Returns:
            IoTEvent: A validated IoT telemetry event.
        """
        device = random.choice(self.devices)
        sensor = device["sensor"]
        location = device["location"]
        value = self._simulate_reading(device)
        battery = self._drain_battery(device)

        is_alert = value > sensor["alert_high"] or value < sensor["alert_low"]

        return IoTEvent(
            source="iot-gateway",
            device_id=device["device_id"],
            sensor_type=sensor["type"],
            value=value,
            unit=sensor["unit"],
            location=str(location["name"]),
            latitude=float(location["lat"]) + random.gauss(0, 0.001),
            longitude=float(location["lon"]) + random.gauss(0, 0.001),
            battery_level=battery,
            firmware_version=device["firmware"],
            is_alert=is_alert,
            timestamp=datetime.utcnow(),
        )

    def generate_batch(self, size: int = 50) -> list[IoTEvent]:
        """Generate a batch of IoT sensor events.

        Args:
            size: Number of events to generate.

        Returns:
            List of validated IoT events.
        """
        return [self.generate() for _ in range(size)]
