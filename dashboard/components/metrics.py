"""KPI metric card components for the dashboard."""

from __future__ import annotations

from typing import Any

import streamlit as st


def render_kpi_cards(metrics: dict[str, Any]) -> None:
    """Render a row of KPI metric cards.

    Args:
        metrics: Dictionary with metric names as keys and
                 dicts containing 'value', 'delta', and 'label'.
    """
    cols = st.columns(len(metrics))

    for col, (key, data) in zip(cols, metrics.items()):
        with col:
            st.metric(
                label=data.get("label", key),
                value=data.get("value", "N/A"),
                delta=data.get("delta"),
                delta_color=data.get("delta_color", "normal"),
            )


def render_status_indicator(status: str, label: str) -> None:
    """Render a colored status indicator.

    Args:
        status: One of 'healthy', 'warning', 'error'.
        label: Display label for the indicator.
    """
    icons = {"healthy": "🟢", "warning": "🟡", "error": "🔴"}
    icon = icons.get(status, "⚪")
    st.markdown(f"{icon} **{label}**: {status.capitalize()}")


def render_metric_with_sparkline(
    label: str,
    value: str,
    history: list[float],
    color: str = "#6366f1",
) -> None:
    """Render a metric with an inline sparkline chart.

    Args:
        label: Metric label.
        value: Current value display.
        history: List of recent historical values.
        color: Sparkline color.
    """
    import plotly.graph_objects as go

    st.markdown(f"**{label}**")
    st.markdown(f"### {value}")

    fig = go.Figure(go.Scatter(
        y=history,
        mode="lines",
        line=dict(color=color, width=2),
        fill="tozeroy",
        fillcolor=f"{color}20",
    ))
    fig.update_layout(
        height=60,
        margin=dict(l=0, r=0, t=0, b=0),
        xaxis=dict(visible=False),
        yaxis=dict(visible=False),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig, use_container_width=True)
