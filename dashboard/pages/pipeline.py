"""Pipeline health monitoring dashboard page."""

from __future__ import annotations

import random
from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(page_title="Pipeline Health - DataStream", page_icon="🏥", layout="wide")


def main() -> None:
    """Render the pipeline health page."""
    st.title("🏥 Pipeline Health")
    st.markdown("---")

    # Status overview
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Producer", "🟢 Active", delta="Healthy")
    with col2:
        st.metric("Consumer", "🟢 Active", delta="Healthy")
    with col3:
        st.metric("Kafka", "🟢 Running", delta="3 brokers")
    with col4:
        st.metric("Uptime", f"{random.randint(1, 72)}h {random.randint(0, 59)}m")

    st.markdown("---")

    # Throughput gauges
    st.subheader("⚡ Throughput")
    col1, col2, col3 = st.columns(3)

    for col, name, rate in [
        (col1, "Producer Rate", random.randint(80, 120)),
        (col2, "Consumer Rate", random.randint(70, 110)),
        (col3, "Processing Rate", random.randint(65, 105)),
    ]:
        with col:
            fig = go.Figure(go.Indicator(
                mode="gauge+number+delta",
                value=rate,
                title={"text": f"{name} (events/sec)"},
                delta={"reference": 100},
                gauge={
                    "axis": {"range": [0, 200]},
                    "bar": {"color": "#6366f1"},
                    "steps": [
                        {"range": [0, 50], "color": "#fee2e2"},
                        {"range": [50, 100], "color": "#fef9c3"},
                        {"range": [100, 200], "color": "#dcfce7"},
                    ],
                    "threshold": {
                        "line": {"color": "red", "width": 4},
                        "thickness": 0.75,
                        "value": 150,
                    },
                },
            ))
            fig.update_layout(height=250, margin=dict(t=50, b=20))
            st.plotly_chart(fig, use_container_width=True)

    st.markdown("---")

    # Consumer lag
    st.subheader("📉 Consumer Lag by Partition")
    col1, col2 = st.columns(2)

    with col1:
        topics = ["ecommerce-events", "clickstream-events", "iot-sensor-events"]
        lag_data = []
        for topic in topics:
            for partition in range(3):
                lag_data.append({
                    "topic": topic,
                    "partition": f"P{partition}",
                    "lag": random.randint(0, 500),
                })
        lag_df = pd.DataFrame(lag_data)
        fig = px.bar(
            lag_df, x="partition", y="lag", color="topic",
            barmode="group", color_discrete_sequence=["#6366f1", "#8b5cf6", "#a78bfa"],
        )
        fig.update_layout(height=350, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("📊 Error Rate")
        now = datetime.now()
        error_data = pd.DataFrame({
            "time": [now - timedelta(minutes=i) for i in range(60, 0, -1)],
            "errors": [random.randint(0, 5) for _ in range(60)],
        })
        fig = px.area(error_data, x="time", y="errors",
                      color_discrete_sequence=["#ef4444"])
        fig.update_layout(height=350, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

    # Sink status
    st.subheader("💾 Sink Status")
    sink_data = pd.DataFrame({
        "Sink": ["PostgreSQL", "Elasticsearch", "File/Parquet"],
        "Status": ["🟢 Connected", "🟢 Connected", "🟢 Writing"],
        "Records Written": [
            f"{random.randint(10000, 50000):,}",
            f"{random.randint(5000, 20000):,}",
            f"{random.randint(15000, 40000):,}",
        ],
        "Errors": [random.randint(0, 10), random.randint(0, 5), random.randint(0, 3)],
        "Buffer Size": [random.randint(0, 100), random.randint(0, 50), random.randint(0, 200)],
        "Last Flush": [
            f"{random.randint(1, 30)}s ago",
            f"{random.randint(1, 30)}s ago",
            f"{random.randint(1, 60)}s ago",
        ],
    })
    st.dataframe(sink_data, use_container_width=True, hide_index=True)

    # Resource usage
    st.subheader("🖥️ Resource Usage")
    col1, col2, col3 = st.columns(3)

    with col1:
        cpu = random.randint(20, 75)
        st.metric("CPU Usage", f"{cpu}%")
        st.progress(cpu / 100)

    with col2:
        mem = random.randint(30, 65)
        st.metric("Memory Usage", f"{mem}%")
        st.progress(mem / 100)

    with col3:
        disk = random.randint(10, 40)
        st.metric("Disk Usage", f"{disk}%")
        st.progress(disk / 100)


if __name__ == "__main__":
    main()
