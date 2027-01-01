"""Live Streamlit dashboard for AIOps Log Intelligence & Incident Triage."""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.storage import fetch_recent_incidents, fetch_recent_metrics  # noqa: E402

DB_PATH = os.getenv("INCIDENTS_DB_PATH", str(ROOT / "data" / "aiops.db"))

SEVERITY_COLORS = {
    "CRITICAL": "#ef4444",
    "HIGH": "#f97316",
    "MEDIUM": "#eab308",
    "LOW": "#3b82f6",
    "INFO": "#22c55e",
}

st.set_page_config(
    page_title="AIOps Log Intelligence",
    page_icon="🛰️",
    layout="wide",
)

st.title("🛰️ Live AIOps Log Intelligence & Incident Triage")
st.caption("Apache Spark Structured Streaming → Log Template Mining → Anomaly Detection → AI Root-Cause Triage")

with st.sidebar:
    st.header("Controls")
    st.text_input("SQLite DB path", value=DB_PATH, key="db_path_display", disabled=True)
    auto_refresh = st.toggle("Auto-refresh", value=True)
    refresh_sec = st.slider("Refresh interval (s)", min_value=2, max_value=15, value=4)
    selected_severity = st.multiselect(
        "Filter severity",
        options=["CRITICAL", "HIGH", "MEDIUM", "LOW"],
        default=["CRITICAL", "HIGH", "MEDIUM", "LOW"],
    )

metrics_rows = fetch_recent_metrics(DB_PATH, limit=400)
incident_rows = fetch_recent_incidents(DB_PATH, limit=50)

if not metrics_rows and not incident_rows:
    st.info(
        "Waiting for streaming data in `data/aiops.db`. "
        "Start the pipeline with `docker compose up --build` (or run Spark in `--source file` mode)."
    )
    if auto_refresh:
        time.sleep(refresh_sec)
        st.rerun()
    st.stop()

metrics_df = pd.DataFrame(metrics_rows)
if not metrics_df.empty:
    metrics_df["window_end_dt"] = pd.to_datetime(metrics_df["window_end"], utc=True, errors="coerce")
    metrics_df = metrics_df.sort_values("window_end_dt")

# Top KPI row
total_windows = len(metrics_df)
anomalous_windows = int(metrics_df["is_anomaly"].sum()) if not metrics_df.empty else 0
latest_error_rate = float(metrics_df["error_rate"].tail(10).mean()) if not metrics_df.empty else 0.0
active_services = int(metrics_df["service"].nunique()) if not metrics_df.empty else 0

kpi1, kpi2, kpi3, kpi4 = st.columns(4)
kpi1.metric("Active Services", active_services)
kpi2.metric("Windows Processed", total_windows)
kpi3.metric("Anomalous Windows", anomalous_windows)
kpi4.metric("Recent Avg Error Rate", f"{latest_error_rate:.1%}")

# Optional benchmark precision/recall if ground-truth labels are present
if not metrics_df.empty and (metrics_df["ground_truth_error_count"] > 0).any():
    y_true = metrics_df["ground_truth_error_count"] > 0
    y_pred = metrics_df["is_anomaly"].astype(bool)
    tp = int((y_true & y_pred).sum())
    fp = int((~y_true & y_pred).sum())
    fn = int((y_true & ~y_pred).sum())
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    with st.expander("📊 Benchmark Evaluation (Ground-Truth Labels Excluded from Model)", expanded=False):
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Precision", f"{precision:.2%}")
        c2.metric("Recall", f"{recall:.2%}")
        c3.metric("F1 Score", f"{f1:.2%}")
        c4.metric("TP / FP / FN", f"{tp} / {fp} / {fn}")

st.divider()

# Charts row
col_left, col_right = st.columns(2)
if not metrics_df.empty:
    with col_left:
        fig_err = px.line(
            metrics_df,
            x="window_end_dt",
            y="error_rate",
            color="service",
            title="Error Rate Over Time (Sliding Window)",
            labels={"window_end_dt": "Event Window End (UTC)", "error_rate": "Error Rate"},
        )
        fig_err.update_yaxes(tickformat=".0%")
        st.plotly_chart(fig_err, use_container_width=True)

    with col_right:
        fig_lat = px.line(
            metrics_df,
            x="window_end_dt",
            y="p95_latency_ms",
            color="service",
            title="p95 Latency (ms) Over Time",
            labels={"window_end_dt": "Event Window End (UTC)", "p95_latency_ms": "p95 Latency (ms)"},
        )
        st.plotly_chart(fig_lat, use_container_width=True)

st.subheader("🚨 Triaged Incidents (AI Root-Cause Analysis)")

filtered_incidents = [inc for inc in incident_rows if inc["severity"] in selected_severity]
if not filtered_incidents:
    st.success("No incidents matching selected severity filters.")
else:
    for inc in filtered_incidents[:20]:
        sev = inc["severity"]
        color = SEVERITY_COLORS.get(sev, "#6b7280")
        header = (
            f"**{sev}** · `{inc['service']}` · "
            f"error rate **{inc['error_rate']:.1%}** ({inc['error_count']}/{inc['total_events']}) · "
            f"p95 **{inc['p95_latency_ms']:.0f}ms** · score **{inc['anomaly_score']:.2f}**"
        )
        with st.expander(header, expanded=(sev in ("CRITICAL", "HIGH"))):
            st.markdown(
                f"<span style='color:{color};font-weight:700;'>● {sev}</span> "
                f"| Provider: `{inc['provider']}` | Confidence: `{inc['confidence']:.0%}` "
                f"| Window: `{inc['window_start']}` → `{inc['window_end']}`",
                unsafe_allow_html=True,
            )
            st.markdown(f"**Root cause:** {inc['root_cause']}")
            st.markdown(f"**Impact:** {inc['impact']}")
            st.markdown("**Recommended actions:**")
            for action in inc.get("recommended_actions", []):
                st.markdown(f"- {action}")
            st.caption(f"Detection signal: {inc['reasoning']}")

            templates = inc.get("top_templates", [])
            if templates:
                st.markdown("**Top deduplicated error templates (sent to LLM instead of raw logs):**")
                st.dataframe(pd.DataFrame(templates), use_container_width=True, hide_index=True)

            traces = inc.get("sample_trace_ids", [])
            if traces:
                st.caption("Sample trace IDs: " + ", ".join(f"`{t}`" for t in traces))

if auto_refresh:
    time.sleep(refresh_sec)
    st.rerun()
