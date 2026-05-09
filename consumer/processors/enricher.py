"""Data enrichment processor for streaming events."""

from __future__ import annotations

import hashlib
import time
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

# Simulated geo-IP lookup table
GEO_DATABASE: dict[str, dict[str, str]] = {
    "US": {"region": "North America", "timezone": "America/New_York", "currency": "USD"},
    "UK": {"region": "Europe", "timezone": "Europe/London", "currency": "GBP"},
    "DE": {"region": "Europe", "timezone": "Europe/Berlin", "currency": "EUR"},
    "FR": {"region": "Europe", "timezone": "Europe/Paris", "currency": "EUR"},
    "JP": {"region": "Asia Pacific", "timezone": "Asia/Tokyo", "currency": "JPY"},
    "IN": {"region": "Asia Pacific", "timezone": "Asia/Kolkata", "currency": "INR"},
    "BR": {"region": "South America", "timezone": "America/Sao_Paulo", "currency": "BRL"},
    "CA": {"region": "North America", "timezone": "America/Toronto", "currency": "CAD"},
    "AU": {"region": "Asia Pacific", "timezone": "Australia/Sydney", "currency": "AUD"},
    "KR": {"region": "Asia Pacific", "timezone": "Asia/Seoul", "currency": "KRW"},
}

# User segment classification rules
SEGMENT_RULES: dict[str, dict[str, Any]] = {
    "high_value": {"min_price": 500.0, "actions": ["purchase"]},
    "browser": {"actions": ["view", "scroll"]},
    "cart_abandoner": {"actions": ["add_to_cart", "remove_from_cart"]},
    "engaged": {"min_duration_ms": 10000},
}

# Device classification
DEVICE_CATEGORIES: dict[str, str] = {
    "desktop": "traditional",
    "mobile": "mobile",
    "tablet": "mobile",
}


class Enricher:
    """Enriches raw events with derived fields and external data.

    Adds geographic information, user segments, device classifications,
    and computed fields to incoming events.
    """

    def __init__(self) -> None:
        self.enriched_count = 0
        self.enrichment_errors = 0

    def enrich(self, event: dict[str, Any]) -> dict[str, Any]:
        """Enrich an event with additional derived fields.

        Args:
            event: Raw event dictionary.

        Returns:
            Enriched event dictionary with added fields.
        """
        try:
            enriched = {**event}
            event_type = event.get("event_type", "unknown")

            # Common enrichments
            enriched["processed_at"] = time.time()
            enriched["processing_lag_ms"] = self._calculate_lag(event)
            enriched["event_hash"] = self._compute_hash(event)

            # Type-specific enrichments
            if event_type == "ecommerce":
                enriched = self._enrich_ecommerce(enriched)
            elif event_type == "clickstream":
                enriched = self._enrich_clickstream(enriched)
            elif event_type == "iot":
                enriched = self._enrich_iot(enriched)

            self.enriched_count += 1
            return enriched

        except Exception as e:
            self.enrichment_errors += 1
            logger.error("enrichment_failed", error=str(e), event_type=event.get("event_type"))
            return event

    def _calculate_lag(self, event: dict[str, Any]) -> float:
        """Calculate processing lag in milliseconds."""
        event_ts = event.get("timestamp")
        if isinstance(event_ts, (int, float)):
            return round((time.time() - event_ts) * 1000, 2)
        return 0.0

    def _compute_hash(self, event: dict[str, Any]) -> str:
        """Compute a deterministic hash for deduplication."""
        key_fields = f"{event.get('event_id', '')}{event.get('timestamp', '')}"
        return hashlib.sha256(key_fields.encode()).hexdigest()[:16]

    def _enrich_ecommerce(self, event: dict[str, Any]) -> dict[str, Any]:
        """Add e-commerce specific enrichments."""
        country = event.get("country", "US")
        geo = GEO_DATABASE.get(country, GEO_DATABASE["US"])
        event["geo_region"] = geo["region"]
        event["geo_timezone"] = geo["timezone"]
        event["local_currency"] = geo["currency"]

        # Revenue calculation
        price = event.get("price", 0.0)
        quantity = event.get("quantity", 1)
        event["total_value"] = round(price * quantity, 2)

        # User segmentation
        event["user_segment"] = self._classify_user_segment(event)

        # Device category
        device = event.get("device_type", "desktop")
        event["device_category"] = DEVICE_CATEGORIES.get(device, "unknown")

        # Price tier
        event["price_tier"] = self._get_price_tier(price)

        return event

    def _enrich_clickstream(self, event: dict[str, Any]) -> dict[str, Any]:
        """Add clickstream specific enrichments."""
        page_url = event.get("page_url", "")

        # Page classification
        event["page_type"] = self._classify_page(page_url)

        # Engagement level based on duration
        duration = event.get("duration_ms", 0)
        if duration > 15000:
            event["engagement_level"] = "high"
        elif duration > 5000:
            event["engagement_level"] = "medium"
        else:
            event["engagement_level"] = "low"

        # Bot detection heuristic
        event["is_likely_bot"] = (
            duration < 100
            and event.get("action") == "page_view"
            and not event.get("referrer_url")
        )

        # Device category
        event["device_category"] = "mobile" if event.get("is_mobile") else "desktop"

        return event

    def _enrich_iot(self, event: dict[str, Any]) -> dict[str, Any]:
        """Add IoT specific enrichments."""
        # Battery health classification
        battery = event.get("battery_level", 100.0)
        if battery < 10:
            event["battery_status"] = "critical"
        elif battery < 30:
            event["battery_status"] = "low"
        elif battery < 60:
            event["battery_status"] = "medium"
        else:
            event["battery_status"] = "good"

        # Firmware status
        firmware = event.get("firmware_version", "1.0.0")
        event["needs_update"] = firmware < "2.0.0"

        # Sensor health from value ranges
        sensor_type = event.get("sensor_type", "")
        value = event.get("value", 0.0)
        event["reading_quality"] = self._assess_reading_quality(sensor_type, value)

        return event

    def _classify_user_segment(self, event: dict[str, Any]) -> str:
        """Classify user into a segment based on behavior."""
        action = event.get("action", "")
        price = event.get("price", 0.0)

        if action == "purchase" and price >= 500:
            return "high_value"
        elif action in ("add_to_cart", "remove_from_cart"):
            return "cart_abandoner"
        elif action in ("view", "scroll"):
            return "browser"
        elif action == "purchase":
            return "buyer"
        return "visitor"

    def _get_price_tier(self, price: float) -> str:
        """Classify price into tiers."""
        if price >= 1000:
            return "premium"
        elif price >= 200:
            return "mid_range"
        elif price >= 50:
            return "budget"
        return "economy"

    def _classify_page(self, url: str) -> str:
        """Classify page URL into a page type."""
        if "/products/" in url:
            return "product_detail"
        elif "/products" in url:
            return "product_list"
        elif "/cart" in url:
            return "cart"
        elif "/checkout" in url:
            return "checkout"
        elif "/account" in url:
            return "account"
        elif "/blog" in url:
            return "blog"
        elif "/search" in url:
            return "search"
        elif url.endswith("/") or url.endswith(".com"):
            return "homepage"
        return "other"

    def _assess_reading_quality(self, sensor_type: str, value: float) -> str:
        """Assess if a sensor reading is within expected ranges."""
        ranges: dict[str, tuple[float, float]] = {
            "temperature": (-40.0, 80.0),
            "humidity": (0.0, 100.0),
            "pressure": (900.0, 1100.0),
            "vibration": (0.0, 20.0),
            "co2": (100.0, 2000.0),
            "noise": (0.0, 130.0),
        }
        expected = ranges.get(sensor_type)
        if expected is None:
            return "unknown"
        low, high = expected
        if low <= value <= high:
            return "normal"
        return "out_of_range"

    def get_stats(self) -> dict[str, int]:
        """Get enrichment processing statistics."""
        return {
            "enriched_count": self.enriched_count,
            "enrichment_errors": self.enrichment_errors,
        }
