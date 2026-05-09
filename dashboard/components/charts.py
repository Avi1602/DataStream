"""Chart components for the dashboard."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go


THEME_COLORS = ["#6366f1", "#8b5cf6", "#a78bfa", "#c4b5fd", "#ddd6fe", "#ede9fe"]


def create_time_series(
    data: pd.DataFrame,
    x_col: str,
    y_cols: list[str],
    title: str = "",
) -> go.Figure:
    """Create a multi-line time series chart.

    Args:
        data: DataFrame with time and value columns.
        x_col: Column name for the x-axis (time).
        y_cols: Column names for the y-axis values.
        title: Chart title.

    Returns:
        Plotly Figure object.
    """
    fig = go.Figure()

    for i, col in enumerate(y_cols):
        color = THEME_COLORS[i % len(THEME_COLORS)]
        fig.add_trace(go.Scatter(
            x=data[x_col],
            y=data[col],
            mode="lines",
            name=col.replace("_", " ").title(),
            line=dict(color=color, width=2),
            fill="tonexty" if i > 0 else "tozeroy",
            fillcolor=f"{color}15",
        ))

    fig.update_layout(
        title=title,
        height=400,
        margin=dict(l=20, r=20, t=40, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        xaxis=dict(showgrid=True, gridcolor="rgba(128,128,128,0.1)"),
        yaxis=dict(showgrid=True, gridcolor="rgba(128,128,128,0.1)"),
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return fig


def create_distribution_pie(
    data: pd.DataFrame,
    names_col: str,
    values_col: str,
    title: str = "",
) -> go.Figure:
    """Create a pie/donut chart for distribution.

    Args:
        data: DataFrame with category and value columns.
        names_col: Column name for categories.
        values_col: Column name for values.
        title: Chart title.

    Returns:
        Plotly Figure object.
    """
    fig = px.pie(
        data,
        names=names_col,
        values=values_col,
        color_discrete_sequence=THEME_COLORS,
        hole=0.4,
    )
    fig.update_layout(
        title=title,
        height=400,
        margin=dict(l=20, r=20, t=40, b=20),
    )
    return fig


def create_bar_chart(
    data: pd.DataFrame,
    x_col: str,
    y_col: str,
    title: str = "",
    horizontal: bool = False,
) -> go.Figure:
    """Create a bar chart with theme styling.

    Args:
        data: DataFrame with category and value columns.
        x_col: Column for categories.
        y_col: Column for values.
        title: Chart title.
        horizontal: If True, create horizontal bars.

    Returns:
        Plotly Figure object.
    """
    if horizontal:
        fig = px.bar(data, y=x_col, x=y_col, orientation="h",
                     color=y_col, color_continuous_scale="Viridis")
    else:
        fig = px.bar(data, x=x_col, y=y_col,
                     color=y_col, color_continuous_scale="Viridis")

    fig.update_layout(
        title=title,
        height=400,
        margin=dict(l=20, r=20, t=40, b=20),
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return fig


def create_heatmap(
    data: pd.DataFrame,
    title: str = "",
) -> go.Figure:
    """Create a heatmap chart.

    Args:
        data: DataFrame with rows as y-axis and columns as x-axis.
        title: Chart title.

    Returns:
        Plotly Figure object.
    """
    fig = go.Figure(go.Heatmap(
        z=data.values,
        x=data.columns.tolist(),
        y=data.index.tolist(),
        colorscale="Viridis",
        showscale=True,
    ))
    fig.update_layout(
        title=title,
        height=400,
        margin=dict(l=20, r=20, t=40, b=20),
    )
    return fig
