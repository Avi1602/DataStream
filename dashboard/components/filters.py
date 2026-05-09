"""Filter sidebar components for the dashboard."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import streamlit as st


def render_filters() -> dict[str, Any]:
    """Render the filter sidebar and return selected filter values.

    Returns:
        Dictionary of selected filter values.
    """
    with st.sidebar:
        st.header("🔧 Filters")
        st.markdown("---")

        # Time range
        time_range = st.selectbox(
            "Time Range",
            ["Last 5 minutes", "Last 15 minutes", "Last 1 hour",
             "Last 6 hours", "Last 24 hours", "Last 7 days"],
            index=2,
        )

        # Source filter
        sources = st.multiselect(
            "Data Sources",
            ["E-Commerce", "Clickstream", "IoT"],
            default=["E-Commerce", "Clickstream", "IoT"],
        )

        # Severity filter
        severities = st.multiselect(
            "Anomaly Severity",
            ["low", "medium", "high", "critical"],
            default=["medium", "high", "critical"],
        )

        st.markdown("---")

        # Advanced filters
        with st.expander("Advanced Filters"):
            min_z_score = st.slider("Min Z-Score", 0.0, 10.0, 3.0, 0.5)
            min_events = st.number_input("Min Events", 0, 10000, 100)
            country = st.text_input("Country Filter", placeholder="e.g., US, UK")

        st.markdown("---")

        # Auto-refresh toggle
        auto_refresh = st.checkbox("Auto Refresh", value=True)

    # Calculate time range
    range_mapping = {
        "Last 5 minutes": timedelta(minutes=5),
        "Last 15 minutes": timedelta(minutes=15),
        "Last 1 hour": timedelta(hours=1),
        "Last 6 hours": timedelta(hours=6),
        "Last 24 hours": timedelta(hours=24),
        "Last 7 days": timedelta(days=7),
    }
    time_delta = range_mapping.get(time_range, timedelta(hours=1))
    start_time = datetime.utcnow() - time_delta

    return {
        "time_range": time_range,
        "start_time": start_time,
        "sources": sources,
        "severities": severities,
        "min_z_score": min_z_score if "min_z_score" in dir() else 3.0,
        "min_events": min_events if "min_events" in dir() else 100,
        "country": country if "country" in dir() else "",
        "auto_refresh": auto_refresh,
    }
