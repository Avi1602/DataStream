"""DataStream Dashboard - Streamlit application entry point.

Multi-page interactive dashboard for real-time pipeline monitoring,
analytics visualization, and anomaly tracking.
"""

from __future__ import annotations

import streamlit as st

st.set_page_config(
    page_title="DataStream Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


def main() -> None:
    """Render the main dashboard page."""
    st.title("📊 DataStream Dashboard")
    st.markdown("---")

    st.markdown("""
    ### Welcome to DataStream
    Real-time data pipeline monitoring and analytics dashboard.

    **Navigate using the sidebar to explore:**
    - 📈 **Overview** — Real-time KPIs and event stream
    - 🔍 **Analytics** — Deep-dive into e-commerce, clickstream, and IoT data
    - 🚨 **Anomalies** — Z-score based anomaly detection and alerts
    - 🏥 **Pipeline Health** — Consumer lag, throughput, and system metrics
    """)

    # Quick stats
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Pipeline Status", "🟢 Running")
    with col2:
        st.metric("Active Sources", "3")
    with col3:
        st.metric("Topics", "3")
    with col4:
        st.metric("Dashboard Version", "1.0.0")

    st.markdown("---")

    st.info(
        "💡 **Tip:** Start the producer and consumer first, then this dashboard "
        "will display live metrics. Run `make demo` for a one-command setup."
    )


if __name__ == "__main__":
    main()
