"""Real-time overview dashboard page."""

from __future__ import annotations

import random
import time

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard.components.metrics import render_kpi_cards
from dashboard.components.charts import create_time_series, create_distribution_pie
from dashboard.utils.data_loader import load_pipeline_metrics, load_recent_events

st.set_page_config(page_title="Overview - DataStream", page_icon="📈", layout="wide")


def main() -> None:
    """Render the real-time overview page."""
    st.title("📈 Real-Time Overview")
    st.markdown("---")

    # Auto-refresh
    refresh_interval = st.sidebar.slider("Refresh interval (sec)", 1, 30, 5)

    # KPI Cards
    metrics = load_pipeline_metrics()
    render_kpi_cards(metrics)

    st.markdown("---")

    # Event stream chart
    col1, col2 = st.columns([2, 1])

    with col1:
        st.subheader("📊 Events Per Second")
        chart_data = pd.DataFrame({
            "time": pd.date_range(end=pd.Timestamp.now(), periods=60, freq="s"),
            "ecommerce": [random.randint(30, 80) for _ in range(60)],
            "clickstream": [random.randint(50, 120) for _ in range(60)],
            "iot": [random.randint(40, 100) for _ in range(60)],
        })
        fig = create_time_series(chart_data, "time", ["ecommerce", "clickstream", "iot"])
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("🔄 Source Distribution")
        source_data = pd.DataFrame({
            "source": ["E-Commerce", "Clickstream", "IoT"],
            "events": [random.randint(5000, 15000) for _ in range(3)],
        })
        fig = create_distribution_pie(source_data, "source", "events")
        st.plotly_chart(fig, use_container_width=True)

    # Recent events table
    st.subheader("📋 Recent Events")
    events_df = load_recent_events(limit=20)
    st.dataframe(events_df, use_container_width=True, height=400)

    # Auto-refresh mechanism
    time.sleep(refresh_interval)
    st.rerun()


if __name__ == "__main__":
    main()
