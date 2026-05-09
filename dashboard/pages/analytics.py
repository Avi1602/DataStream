"""Deep analytics dashboard page."""

from __future__ import annotations

import random

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard.components.charts import create_bar_chart, create_heatmap
from dashboard.components.filters import render_filters

st.set_page_config(page_title="Analytics - DataStream", page_icon="🔍", layout="wide")


def main() -> None:
    """Render the analytics page."""
    st.title("🔍 Deep Analytics")
    st.markdown("---")

    # Filters
    filters = render_filters()

    tab1, tab2, tab3 = st.tabs(["🛒 E-Commerce", "🖱️ Clickstream", "🌡️ IoT Sensors"])

    with tab1:
        _render_ecommerce_analytics(filters)

    with tab2:
        _render_clickstream_analytics(filters)

    with tab3:
        _render_iot_analytics(filters)


def _render_ecommerce_analytics(filters: dict) -> None:
    """Render e-commerce analytics section."""
    st.subheader("Revenue by Category")
    categories = ["Electronics", "Clothing", "Home & Garden", "Books", "Sports"]
    revenue_data = pd.DataFrame({
        "category": categories,
        "revenue": [random.uniform(10000, 80000) for _ in categories],
        "orders": [random.randint(100, 1000) for _ in categories],
    })
    fig = create_bar_chart(revenue_data, "category", "revenue", "Revenue by Product Category")
    st.plotly_chart(fig, use_container_width=True)

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Conversion Funnel")
        funnel_data = pd.DataFrame({
            "stage": ["View", "Add to Cart", "Checkout", "Purchase"],
            "users": [10000, 3500, 1800, 1200],
        })
        fig = go.Figure(go.Funnel(
            y=funnel_data["stage"],
            x=funnel_data["users"],
            marker={"color": ["#6366f1", "#8b5cf6", "#a78bfa", "#c4b5fd"]},
        ))
        fig.update_layout(height=400, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Revenue by Country")
        countries = ["US", "UK", "DE", "FR", "JP", "IN"]
        country_data = pd.DataFrame({
            "country": countries,
            "revenue": [random.uniform(5000, 50000) for _ in countries],
        })
        fig = px.bar(country_data, x="country", y="revenue", color="revenue",
                     color_continuous_scale="Viridis")
        fig.update_layout(height=400, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)


def _render_clickstream_analytics(filters: dict) -> None:
    """Render clickstream analytics section."""
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Page Performance")
        pages = ["/", "/products", "/cart", "/checkout", "/search"]
        page_data = pd.DataFrame({
            "page": pages,
            "views": [random.randint(500, 5000) for _ in pages],
            "avg_duration_ms": [random.randint(1000, 15000) for _ in pages],
        })
        fig = px.scatter(page_data, x="views", y="avg_duration_ms", text="page",
                         size="views", color="avg_duration_ms",
                         color_continuous_scale="RdYlGn_r")
        fig.update_layout(height=400, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Browser Distribution")
        browsers = ["Chrome", "Safari", "Firefox", "Edge", "Opera"]
        browser_data = pd.DataFrame({
            "browser": browsers,
            "users": [4500, 2500, 1500, 1000, 500],
        })
        fig = px.pie(browser_data, names="browser", values="users",
                     color_discrete_sequence=px.colors.qualitative.Set2)
        fig.update_layout(height=400, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)


def _render_iot_analytics(filters: dict) -> None:
    """Render IoT sensor analytics section."""
    st.subheader("Sensor Readings Heatmap")
    sensors = ["temperature", "humidity", "pressure", "vibration", "co2", "noise"]
    locations = ["Factory A", "Factory B", "Warehouse N", "Warehouse S", "DC 1", "DC 2"]
    heatmap_data = pd.DataFrame(
        [[random.uniform(0, 100) for _ in locations] for _ in sensors],
        index=sensors,
        columns=locations,
    )
    fig = create_heatmap(heatmap_data, "Sensor Readings by Location")
    st.plotly_chart(fig, use_container_width=True)

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Battery Levels")
        battery_data = pd.DataFrame({
            "device": [f"Device {i}" for i in range(20)],
            "battery": [random.uniform(5, 100) for _ in range(20)],
        })
        fig = px.bar(battery_data, x="device", y="battery",
                     color="battery", color_continuous_scale="RdYlGn")
        fig.update_layout(height=350, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Alert Distribution")
        alert_data = pd.DataFrame({
            "sensor_type": sensors,
            "alerts": [random.randint(0, 50) for _ in sensors],
        })
        fig = px.bar(alert_data, x="sensor_type", y="alerts",
                     color="alerts", color_continuous_scale="Reds")
        fig.update_layout(height=350, margin=dict(t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)


if __name__ == "__main__":
    main()
