"""Anomaly detection dashboard page."""

from __future__ import annotations

import random
from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(page_title="Anomalies - DataStream", page_icon="🚨", layout="wide")


def main() -> None:
    """Render the anomaly detection page."""
    st.title("🚨 Anomaly Detection")
    st.markdown("---")

    # Anomaly summary
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Anomalies", random.randint(15, 50), delta=f"+{random.randint(1, 5)}")
    with col2:
        st.metric("Critical", random.randint(1, 5), delta=f"+{random.randint(0, 2)}")
    with col3:
        st.metric("Anomaly Rate", f"{random.uniform(0.5, 3.0):.2f}%")
    with col4:
        st.metric("Avg Z-Score", f"{random.uniform(3.0, 5.5):.2f}")

    st.markdown("---")

    # Anomaly timeline
    st.subheader("📅 Anomaly Timeline")
    now = datetime.now()
    timeline_data = pd.DataFrame({
        "timestamp": [now - timedelta(minutes=random.randint(0, 120)) for _ in range(30)],
        "z_score": [random.uniform(3.0, 8.0) * random.choice([-1, 1]) for _ in range(30)],
        "severity": random.choices(["low", "medium", "high", "critical"], weights=[40, 30, 20, 10], k=30),
        "source": random.choices(["ecommerce", "clickstream", "iot"], k=30),
    })
    color_map = {"low": "#60a5fa", "medium": "#fbbf24", "high": "#f97316", "critical": "#ef4444"}
    fig = px.scatter(
        timeline_data, x="timestamp", y="z_score", color="severity",
        size=timeline_data["z_score"].abs(), symbol="source",
        color_discrete_map=color_map,
        title="Anomalies Over Time",
    )
    fig.add_hline(y=3.0, line_dash="dash", line_color="orange", annotation_text="Threshold (+3σ)")
    fig.add_hline(y=-3.0, line_dash="dash", line_color="orange", annotation_text="Threshold (-3σ)")
    fig.update_layout(height=450, margin=dict(t=40, b=20))
    st.plotly_chart(fig, use_container_width=True)

    # Z-score distribution
    col1, col2 = st.columns(2)
    with col1:
        st.subheader("📊 Z-Score Distribution")
        z_scores = [random.gauss(0, 1.5) for _ in range(1000)]
        # Add some anomalies
        z_scores.extend([random.uniform(3.5, 7.0) * random.choice([-1, 1]) for _ in range(30)])
        fig = go.Figure()
        fig.add_trace(go.Histogram(x=z_scores, nbinsx=50, marker_color="#6366f1"))
        fig.add_vline(x=3.0, line_dash="dash", line_color="red")
        fig.add_vline(x=-3.0, line_dash="dash", line_color="red")
        fig.update_layout(height=350, xaxis_title="Z-Score", yaxis_title="Frequency", margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("🔥 Anomalies by Source")
        source_anomalies = pd.DataFrame({
            "source": ["E-Commerce", "Clickstream", "IoT"],
            "count": [random.randint(5, 20), random.randint(3, 15), random.randint(8, 25)],
        })
        fig = px.pie(source_anomalies, names="source", values="count",
                     color_discrete_sequence=["#6366f1", "#8b5cf6", "#a78bfa"])
        fig.update_layout(height=350, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

    # Anomaly detail table
    st.subheader("📋 Recent Anomalies")
    detail_df = pd.DataFrame({
        "Timestamp": [now - timedelta(minutes=i * 3) for i in range(15)],
        "Source": random.choices(["ecommerce", "clickstream", "iot"], k=15),
        "Metric": [f"metric_{random.randint(1, 10)}" for _ in range(15)],
        "Value": [round(random.uniform(10, 500), 2) for _ in range(15)],
        "Z-Score": [round(random.uniform(3.0, 7.0) * random.choice([-1, 1]), 2) for _ in range(15)],
        "Severity": random.choices(["low", "medium", "high", "critical"], weights=[30, 35, 25, 10], k=15),
    })
    st.dataframe(detail_df, use_container_width=True, height=400)


if __name__ == "__main__":
    main()
