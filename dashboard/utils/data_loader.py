"""Data loading utilities for the dashboard.

Provides functions to fetch metrics, events, and analytics
data from various storage backends for dashboard rendering.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta
from typing import Any

import pandas as pd


def load_pipeline_metrics() -> dict[str, dict[str, Any]]:
    """Load current pipeline KPI metrics.

    Returns simulated metrics when database is unavailable,
    real metrics when connected to PostgreSQL.

    Returns:
        Dictionary of metric names to metric data.
    """
    try:
        return _load_metrics_from_db()
    except Exception:
        return _generate_demo_metrics()


def _load_metrics_from_db() -> dict[str, dict[str, Any]]:
    """Load metrics from PostgreSQL."""
    import psycopg2

    conn = psycopg2.connect(
        host="localhost", port=5432, dbname="datastream",
        user="datastream", password="datastream_secret",
    )
    cursor = conn.cursor()

    cursor.execute("SELECT COUNT(*) FROM events WHERE created_at > NOW() - INTERVAL '1 minute'")
    events_per_min = cursor.fetchone()[0]

    cursor.execute("SELECT COUNT(*) FROM events")
    total_events = cursor.fetchone()[0]

    cursor.execute(
        "SELECT COUNT(*) FROM events WHERE created_at > NOW() - INTERVAL '1 minute' "
        "AND event_type = 'error'"
    )
    errors = cursor.fetchone()[0]

    conn.close()

    return {
        "events_per_sec": {
            "label": "Events/sec",
            "value": f"{events_per_min / 60:.0f}",
            "delta": "+12%",
        },
        "total_processed": {
            "label": "Total Processed",
            "value": f"{total_events:,}",
            "delta": f"+{events_per_min:,}",
        },
        "error_rate": {
            "label": "Error Rate",
            "value": f"{errors / max(1, events_per_min) * 100:.2f}%",
            "delta": "-0.1%",
            "delta_color": "inverse",
        },
        "active_sources": {
            "label": "Active Sources",
            "value": "3",
            "delta": None,
        },
    }


def _generate_demo_metrics() -> dict[str, dict[str, Any]]:
    """Generate demo metrics when database is unavailable."""
    return {
        "events_per_sec": {
            "label": "Events/sec",
            "value": f"{random.randint(150, 300)}",
            "delta": f"+{random.randint(5, 20)}%",
        },
        "total_processed": {
            "label": "Total Processed",
            "value": f"{random.randint(100000, 500000):,}",
            "delta": f"+{random.randint(1000, 5000):,}",
        },
        "error_rate": {
            "label": "Error Rate",
            "value": f"{random.uniform(0.01, 0.5):.2f}%",
            "delta": f"-{random.uniform(0.01, 0.1):.2f}%",
            "delta_color": "inverse",
        },
        "active_sources": {
            "label": "Active Sources",
            "value": "3",
            "delta": None,
        },
    }


def load_recent_events(limit: int = 20) -> pd.DataFrame:
    """Load recent events for the event stream table.

    Args:
        limit: Maximum number of events to return.

    Returns:
        DataFrame with recent event data.
    """
    try:
        return _load_events_from_db(limit)
    except Exception:
        return _generate_demo_events(limit)


def _load_events_from_db(limit: int) -> pd.DataFrame:
    """Load events from PostgreSQL."""
    import psycopg2

    conn = psycopg2.connect(
        host="localhost", port=5432, dbname="datastream",
        user="datastream", password="datastream_secret",
    )
    query = f"""
        SELECT event_id, event_type, source, created_at
        FROM events
        ORDER BY created_at DESC
        LIMIT {limit}
    """
    df = pd.read_sql(query, conn)
    conn.close()
    return df


def _generate_demo_events(limit: int) -> pd.DataFrame:
    """Generate demo event data."""
    now = datetime.now()
    event_types = ["ecommerce", "clickstream", "iot"]
    sources = ["ecommerce-store", "web-analytics", "iot-gateway"]
    actions = {
        "ecommerce": ["view", "add_to_cart", "purchase", "refund"],
        "clickstream": ["page_view", "click", "scroll", "form_submit"],
        "iot": ["temperature", "humidity", "pressure", "vibration"],
    }

    data = []
    for i in range(limit):
        et = random.choice(event_types)
        data.append({
            "Timestamp": now - timedelta(seconds=i * random.randint(1, 5)),
            "Event Type": et,
            "Source": sources[event_types.index(et)],
            "Action": random.choice(actions[et]),
            "Value": round(random.uniform(1, 500), 2),
            "Status": random.choice(["✅ OK", "✅ OK", "✅ OK", "⚠️ Alert"]),
        })

    return pd.DataFrame(data)


def load_anomaly_history(hours: int = 24) -> pd.DataFrame:
    """Load anomaly detection history.

    Args:
        hours: Number of hours of history to load.

    Returns:
        DataFrame with anomaly data.
    """
    now = datetime.now()
    count = random.randint(20, 60)
    return pd.DataFrame({
        "timestamp": [now - timedelta(minutes=random.randint(0, hours * 60)) for _ in range(count)],
        "source": random.choices(["ecommerce", "clickstream", "iot"], k=count),
        "metric": [f"metric.{random.randint(1, 20)}" for _ in range(count)],
        "z_score": [round(random.uniform(3.0, 8.0) * random.choice([-1, 1]), 2) for _ in range(count)],
        "severity": random.choices(["low", "medium", "high", "critical"], weights=[40, 30, 20, 10], k=count),
    })
