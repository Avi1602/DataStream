"""Pydantic event schemas for data validation."""

from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class EventType(str, Enum):
    """Supported event types."""

    ECOMMERCE = "ecommerce"
    CLICKSTREAM = "clickstream"
    IOT = "iot"


class BaseEvent(BaseModel):
    """Base event schema shared by all event types."""

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    source: str
    metadata: dict[str, str] = Field(default_factory=dict)


class EcommerceEvent(BaseEvent):
    """E-commerce transaction event."""

    event_type: EventType = EventType.ECOMMERCE
    user_id: str
    session_id: str
    action: str  # view, add_to_cart, purchase, refund
    product_id: str
    product_category: str
    product_name: str
    price: float = Field(ge=0)
    quantity: int = Field(ge=1, default=1)
    currency: str = "USD"
    payment_method: Optional[str] = None
    device_type: str = "desktop"
    country: str = "US"


class ClickstreamEvent(BaseEvent):
    """Website clickstream event."""

    event_type: EventType = EventType.CLICKSTREAM
    user_id: str
    session_id: str
    page_url: str
    referrer_url: Optional[str] = None
    action: str  # page_view, click, scroll, form_submit
    element_id: Optional[str] = None
    duration_ms: int = Field(ge=0, default=0)
    viewport_width: int = 1920
    viewport_height: int = 1080
    browser: str = "Chrome"
    os: str = "Windows"
    is_mobile: bool = False


class IoTEvent(BaseEvent):
    """IoT sensor telemetry event."""

    event_type: EventType = EventType.IOT
    device_id: str
    sensor_type: str  # temperature, humidity, pressure, vibration
    value: float
    unit: str
    location: str
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    battery_level: float = Field(ge=0, le=100)
    firmware_version: str = "1.0.0"
    is_alert: bool = False
