# dashboard/app.py
import os
import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import urllib.parse
from typing import Optional
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta
import socket

st.set_page_config(page_title="Real-Time Clickstream KPIs", layout="wide")

# --- Config / env ---
PG_HOST = os.environ.get("POSTGRES_HOST", "localhost")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "clickstream")
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "postgres")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093")
HDFS_NAMENODE = os.environ.get("HDFS_NAMENODE", "hdfs://namenode:8020")

CACHE_TTL = 5  # seconds for st.cache_data
DISPLAY_TZ = "Asia/Kolkata"

def show_local_time(df: Optional[pd.DataFrame]) -> Optional[pd.DataFrame]:
    if df is None or df.empty:
        return df

    out = df.copy()
    for column in ("window_start", "window_end"):
        if column in out.columns:
            converted = pd.to_datetime(out[column], errors="coerce")
            out[column] = (
                converted.dt.tz_localize("UTC")
                .dt.tz_convert(DISPLAY_TZ)
                .dt.tz_localize(None)
            )
    return out

def make_engine():
    password = urllib.parse.quote_plus(PG_PASS or "")
    url = f"postgresql://{PG_USER}:{password}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url, connect_args={})

def parse_host_port(value: str, default_port: int) -> tuple[str, int]:
    if "://" in value:
        value = value.split("://", 1)[1]
    value = value.split("/", 1)[0]
    host, _, port = value.partition(":")
    return host, int(port or default_port)

def can_connect(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False

def status_badge(label: str, ok: bool, detail: str = ""):
    icon = "🟢" if ok else "🔴"
    st.sidebar.write(f"{icon} **{label}**")
    if detail:
        st.sidebar.caption(detail)

@st.cache_data(ttl=CACHE_TTL)
def pipeline_health(_engine) -> dict:
    health = {
        "postgres": False,
        "kafka": False,
        "hdfs": False,
        "spark_fresh": False,
        "latest_window": None,
        "latest_age_seconds": None,
        "counts": {},
        "error": None,
    }

    try:
        with _engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            health["postgres"] = True

            for table_name in ("active_users", "top_products", "conversion_rates"):
                health["counts"][table_name] = int(conn.execute(text(f"SELECT COUNT(*) FROM {table_name}")).scalar() or 0)

            row = conn.execute(text("""
                SELECT MAX(window_start) AS latest_window,
                       EXTRACT(EPOCH FROM (NOW() - MAX(window_start))) AS age_seconds
                FROM active_users
            """)).fetchone()
            if row and row[0] is not None:
                health["latest_window"] = row[0]
                health["latest_age_seconds"] = int(row[1])
                health["spark_fresh"] = health["latest_age_seconds"] <= 180
    except Exception as e:
        health["error"] = str(e).splitlines()[0]

    kafka_host, kafka_port = parse_host_port(KAFKA_BOOTSTRAP_SERVERS.split(",", 1)[0], 9093)
    hdfs_host, hdfs_port = parse_host_port(HDFS_NAMENODE, 8020)
    health["kafka"] = can_connect(kafka_host, kafka_port)
    health["hdfs"] = can_connect(hdfs_host, hdfs_port)
    return health

@st.cache_data(ttl=CACHE_TTL)
def read_table_sample(_engine, table_name: str, limit: int = 5) -> (Optional[pd.DataFrame], Optional[str]):
    """Return (df, error). df may be empty DataFrame or None on error.
       error is None on success, or a short error string."""
    try:
        with _engine.connect() as conn:
            exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": table_name}).scalar()
            if not exists:
                return None, f"table '{table_name}' not found"
            q = text(f"SELECT * FROM {table_name} ORDER BY 1 DESC LIMIT :limit")
            df = pd.read_sql(q, conn, params={"limit": limit})
            return show_local_time(df), None
    except SQLAlchemyError as e:
        return None, f"DB error: {str(e).splitlines()[0]}"
    except Exception as e:
        return None, f"unexpected: {e}"

@st.cache_data(ttl=CACHE_TTL)
def read_table_time_range(_engine, table_name: str, time_column: str = "window_start", hours: int = 1) -> (Optional[pd.DataFrame], Optional[str]):
    """Return (df, error) for time range query."""
    try:
        with _engine.connect() as conn:
            exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": table_name}).scalar()
            if not exists:
                return None, f"table '{table_name}' not found"
            # Get data from last N hours
            q = text(f"""
                SELECT * FROM {table_name} 
                WHERE {time_column} >= NOW() - INTERVAL '{hours} hours'
                ORDER BY {time_column} DESC
            """)
            df = pd.read_sql(q, conn)
            if not df.empty and time_column in df.columns:
                df[time_column] = pd.to_datetime(df[time_column])
            return show_local_time(df), None
    except SQLAlchemyError as e:
        return None, f"DB error: {str(e).splitlines()[0]}"
    except Exception as e:
        return None, f"unexpected: {e}"

@st.cache_data(ttl=CACHE_TTL)
def read_table_all(_engine, table_name: str, limit: int = 1000) -> (Optional[pd.DataFrame], Optional[str]):
    """Return (df, error) for all recent data."""
    try:
        with _engine.connect() as conn:
            exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": table_name}).scalar()
            if not exists:
                return None, f"table '{table_name}' not found"
            q = text(f"SELECT * FROM {table_name} ORDER BY 1 DESC LIMIT :limit")
            df = pd.read_sql(q, conn, params={"limit": limit})
            return show_local_time(df), None
    except SQLAlchemyError as e:
        return None, f"DB error: {str(e).splitlines()[0]}"
    except Exception as e:
        return None, f"unexpected: {e}"

@st.cache_data(ttl=CACHE_TTL)
def read_latest_active_users(_engine) -> (Optional[pd.DataFrame], Optional[str]):
    try:
        with _engine.connect() as conn:
            q = text("""
                SELECT window_start, window_end, SUM(active_users)::INTEGER AS active_users
                FROM active_users
                WHERE window_start = (SELECT MAX(window_start) FROM active_users)
                GROUP BY window_start, window_end
                ORDER BY window_start DESC
                LIMIT 1
            """)
            return show_local_time(pd.read_sql(q, conn)), None
    except Exception as e:
        return None, str(e).splitlines()[0]

@st.cache_data(ttl=CACHE_TTL)
def read_top_products_summary(_engine, limit: int = 500) -> (Optional[pd.DataFrame], Optional[str]):
    try:
        with _engine.connect() as conn:
            q = text("""
                SELECT product_id, SUM(views)::INTEGER AS total_views
                FROM (
                    SELECT product_id, views
                    FROM top_products
                    ORDER BY window_start DESC
                    LIMIT :limit
                ) recent_top_products
                GROUP BY product_id
                ORDER BY total_views DESC
            """)
            return pd.read_sql(q, conn, params={"limit": limit}), None
    except Exception as e:
        return None, str(e).splitlines()[0]

@st.cache_data(ttl=CACHE_TTL)
def read_latest_conversion(_engine) -> (Optional[pd.DataFrame], Optional[str]):
    try:
        with _engine.connect() as conn:
            q = text("""
                SELECT
                    window_start,
                    window_end,
                    SUM(page_view)::INTEGER AS page_view,
                    SUM(add_to_cart)::INTEGER AS add_to_cart,
                    SUM(purchase)::INTEGER AS purchase,
                    SUM(search)::INTEGER AS search,
                    CASE
                        WHEN SUM(page_view) > 0 THEN SUM(purchase)::DOUBLE PRECISION / SUM(page_view)
                        ELSE 0
                    END AS conversion_rate
                FROM conversion_rates
                WHERE window_start = (SELECT MAX(window_start) FROM conversion_rates)
                GROUP BY window_start, window_end
                ORDER BY window_start DESC
                LIMIT 1
            """)
            return show_local_time(pd.read_sql(q, conn)), None
    except Exception as e:
        return None, str(e).splitlines()[0]

@st.cache_data(ttl=CACHE_TTL)
def read_active_users_trend(_engine, limit: int = 200) -> (Optional[pd.DataFrame], Optional[str]):
    try:
        with _engine.connect() as conn:
            q = text("""
                SELECT window_start, window_end, SUM(active_users)::INTEGER AS active_users
                FROM active_users
                GROUP BY window_start, window_end
                ORDER BY window_start DESC
                LIMIT :limit
            """)
            return show_local_time(pd.read_sql(q, conn, params={"limit": limit})), None
    except Exception as e:
        return None, str(e).splitlines()[0]

@st.cache_data(ttl=CACHE_TTL)
def read_conversion_trend(_engine, limit: int = 200) -> (Optional[pd.DataFrame], Optional[str]):
    try:
        with _engine.connect() as conn:
            q = text("""
                SELECT
                    window_start,
                    window_end,
                    SUM(page_view)::INTEGER AS page_view,
                    SUM(add_to_cart)::INTEGER AS add_to_cart,
                    SUM(purchase)::INTEGER AS purchase,
                    SUM(search)::INTEGER AS search,
                    CASE
                        WHEN SUM(page_view) > 0 THEN SUM(purchase)::DOUBLE PRECISION / SUM(page_view)
                        ELSE 0
                    END AS conversion_rate
                FROM conversion_rates
                GROUP BY window_start, window_end
                ORDER BY window_start DESC
                LIMIT :limit
            """)
            return show_local_time(pd.read_sql(q, conn, params={"limit": limit})), None
    except Exception as e:
        return None, str(e).splitlines()[0]

def run_db_diagnostics(engine):
    """Return diagnostics dict with table list, counts, samples and any errors."""
    out = {"tables": [], "results": {}, "errors": []}
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name"
            )).fetchall()
            table_names = [r[0] for r in rows]
            out["tables"] = table_names
            for tbl in ("active_users","top_products","conversion_rates"):
                try:
                    exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": tbl}).scalar()
                    if not exists:
                        out["results"][tbl] = {"exists": False, "count": 0, "sample": []}
                        continue
                    cnt = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar()
                    sample = conn.execute(text(f"SELECT * FROM {tbl} ORDER BY 1 DESC LIMIT 5")).fetchall()
                    cols = [c for c in conn.execute(text(f"SELECT column_name FROM information_schema.columns WHERE table_name=:t ORDER BY ordinal_position"), {"t": tbl}).fetchall()]
                    # cols returns list of single-tuple rows; flatten if available
                    try:
                        col_names = [c[0] for c in cols]
                    except Exception:
                        col_names = []
                    sample_df = pd.DataFrame(sample, columns=col_names) if sample and col_names else pd.DataFrame(sample)
                    sample_df = show_local_time(sample_df)
                    out["results"][tbl] = {"exists": True, "count": int(cnt), "sample": sample_df}
                except Exception as e:
                    out["results"][tbl] = {"exists": False, "error": str(e).splitlines()[0]}
    except Exception as e:
        out["errors"].append(str(e).splitlines()[0])
    return out

def small_kpi_box(title: str, value: str, subtitle: Optional[str] = None):
    st.markdown(f"### {title}")
    st.markdown(f"#### {value}")
    if subtitle:
        st.caption(subtitle)

# --- UI ---
st.title("Real-Time Clickstream KPIs")

engine = None
db_error = None
try:
    engine = make_engine()
    # quick sanity check
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
except Exception as e:
    engine = None
    db_error = str(e)

if db_error:
    st.error(f"Postgres connection error — check env and DB. {db_error}")
    st.info("Set POSTGRES_* env vars and ensure the database is running. Example defaults are used by the generator/spark scripts.")
    st.stop()

st.sidebar.title("Pipeline Health")
health = pipeline_health(engine)

status_badge("PostgreSQL", health["postgres"], "KPI serving database")
status_badge("Kafka", health["kafka"], KAFKA_BOOTSTRAP_SERVERS)
status_badge("Spark Streaming", health["spark_fresh"], "Fresh writes detected" if health["spark_fresh"] else "No recent active_users window")
status_badge("HDFS Namenode", health["hdfs"], HDFS_NAMENODE)

if health["latest_window"] is not None:
    latest_display = show_local_time(pd.DataFrame([{"window_start": health["latest_window"]}]))
    st.sidebar.metric("Last KPI Window", str(latest_display.iloc[0]["window_start"]))
    st.sidebar.metric("Data Age", f"{health['latest_age_seconds']} sec")
else:
    st.sidebar.metric("Last KPI Window", "N/A")

st.sidebar.markdown("---")
st.sidebar.subheader("Live Alerts")
alerts = []
if not health["postgres"]:
    alerts.append(("PostgreSQL connection issue", "Database is not reachable."))
if not health["kafka"]:
    alerts.append(("Kafka connection issue", "Broker port is not reachable."))
if not health["hdfs"]:
    alerts.append(("HDFS connection issue", "Namenode port is not reachable."))
if health["latest_age_seconds"] is not None and health["latest_age_seconds"] > 180:
    alerts.append(("Data delay detected", f"Latest KPI window is {health['latest_age_seconds']} seconds old."))
if not alerts:
    st.sidebar.success("All pipeline checks look good.")
else:
    for title, detail in alerts:
        st.sidebar.warning(f"{title}: {detail}")

# KPI Cards at the top
col1, col2, col3, col4 = st.columns([1, 1, 1, 1])

# ACTIVE USERS (latest minute)
with col1:
    df_active, err = read_latest_active_users(engine)
    if err:
        st.metric("Active Users", "N/A", delta=None)
    else:
        if df_active is None or df_active.empty:
            st.metric("Active Users", "0", delta=None)
        else:
            try:
                latest = df_active.iloc[0]
                if "active_users" in df_active.columns:
                    value = int(latest["active_users"])
                    st.metric("Active Users (Last Min)", value, delta=None)
                else:
                    st.metric("Active Users", "N/A", delta=None)
            except Exception:
                st.metric("Active Users", "N/A", delta=None)

# CONVERSION RATE (latest window)
with col2:
    df_conv, err = read_latest_conversion(engine)
    if err:
        st.metric("Conversion Rate", "N/A", delta=None)
    else:
        if df_conv is None or df_conv.empty:
            st.metric("Conversion Rate", "0.00%", delta=None)
        else:
            if "conversion_rate" in df_conv.columns:
                val = df_conv.iloc[0].get("conversion_rate", 0)
                st.metric("Conversion Rate", f"{val:.2%}", delta=None)
            else:
                st.metric("Conversion Rate", "N/A", delta=None)

# TOP PRODUCT (by views)
with col3:
    df_top, err = read_top_products_summary(engine, limit=500)
    if err:
        st.metric("Top Product", "N/A", delta=None)
    else:
        if df_top is None or df_top.empty:
            st.metric("Top Product", "N/A", delta=None)
        else:
            first = df_top.iloc[0]
            prod = first.get("product_id", "N/A") if "product_id" in df_top.columns else "N/A"
            views = first.get("total_views", 0) if "total_views" in df_top.columns else 0
            st.metric("Top Product", str(prod), delta=f"{int(views)} views")

# TOTAL EVENTS
with col4:
    df_conv_all, _ = read_table_all(engine, "conversion_rates", limit=100)
    if df_conv_all is not None and not df_conv_all.empty:
        total_events = df_conv_all[["page_view", "add_to_cart", "purchase", "search"]].sum().sum() if all(col in df_conv_all.columns for col in ["page_view", "add_to_cart", "purchase", "search"]) else 0
        st.metric("Total Events", f"{int(total_events):,}", delta=None)
    else:
        st.metric("Total Events", "0", delta=None)

st.markdown("---")

# Charts Section
st.header("📊 Real-Time Analytics Dashboard")
st.caption("Times are displayed in IST. Incoming event timestamps are generated in UTC and converted for presentation.")

# Active Users Trend Chart
st.subheader("👥 Active Users Over Time")
df_active_all, err_active = read_active_users_trend(engine, limit=200)
if err_active:
    st.warning(f"Active users data not available: {err_active}")
else:
    if df_active_all is None or df_active_all.empty:
        st.info("Waiting for data...")
    else:
        if "window_start" in df_active_all.columns and "active_users" in df_active_all.columns:
            df_active_all["window_start"] = pd.to_datetime(df_active_all["window_start"])
            df_active_all = df_active_all.sort_values("window_start")
            
            fig = px.line(
                df_active_all, 
                x="window_start", 
                y="active_users",
                title="Active Users Trend (Last Minute Windows)",
                labels={"window_start": "Time (IST)", "active_users": "Active Users"},
                markers=True
            )
            fig.update_layout(
                xaxis_title="Time (IST)",
                yaxis_title="Active Users",
                hovermode="x unified",
                template="plotly_dark"
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Data structure issue - waiting for proper data format...")

# Top Products Chart
st.subheader("🛍️ Top Products by Views")
df_top_all, err_top = read_top_products_summary(engine, limit=500)
if err_top:
    st.warning(f"Top products not accessible: {err_top}")
else:
    if df_top_all is None or df_top_all.empty:
        st.info("Waiting for data...")
    else:
        if "product_id" in df_top_all.columns and "total_views" in df_top_all.columns:
            product_views = df_top_all.set_index("product_id")["total_views"].head(20).sort_values()
            
            fig = px.bar(
                x=product_views.values,
                y=product_views.index,
                orientation='h',
                title="Top 20 Products by Recent Views",
                labels={"x": "Recent Views", "y": "Product ID"},
                color=product_views.values,
                color_continuous_scale="Viridis",
                text=product_views.index
            )
            fig.update_traces(
                textposition="inside",
                insidetextanchor="start",
                cliponaxis=False,
                hovertemplate="Product: %{y}<br>Recent Views: %{x}<extra></extra>"
            )
            fig.update_layout(
                xaxis_title="Recent Views",
                yaxis_title="Product ID",
                template="plotly_dark",
                showlegend=False,
                coloraxis_showscale=False,
                margin=dict(l=130, r=40, t=70, b=55)
            )
            fig.update_yaxes(automargin=True)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Data structure issue - waiting for proper data format...")

# Conversion Rate Trend
st.subheader("📈 Conversion Rate Trend")
df_conv_all, err_conv = read_conversion_trend(engine, limit=200)
if err_conv:
    st.warning(f"Conversion rates not accessible: {err_conv}")
else:
    if df_conv_all is None or df_conv_all.empty:
        st.info("Waiting for data...")
    else:
        if "window_start" in df_conv_all.columns and "conversion_rate" in df_conv_all.columns:
            df_conv_all["window_start"] = pd.to_datetime(df_conv_all["window_start"])
            df_conv_all = df_conv_all.sort_values("window_start")
            
            fig = px.line(
                df_conv_all,
                x="window_start",
                y="conversion_rate",
                title="Conversion Rate Over Time",
                labels={"window_start": "Time (IST)", "conversion_rate": "Conversion Rate"},
                markers=True
            )
            fig.update_layout(
                xaxis_title="Time (IST)",
                yaxis_title="Conversion Rate",
                yaxis_tickformat=".2%",
                hovermode="x unified",
                template="plotly_dark"
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Data structure issue - waiting for proper data format...")

# Event Types Distribution
st.subheader("📊 Event Types Distribution")
if df_conv_all is not None and not df_conv_all.empty:
    if all(col in df_conv_all.columns for col in ["page_view", "add_to_cart", "purchase", "search"]):
        # Get latest window data
        latest_events = df_conv_all.iloc[0] if len(df_conv_all) > 0 else None
        if latest_events is not None:
            event_data = {
                "Page Views": int(latest_events.get("page_view", 0)),
                "Add to Cart": int(latest_events.get("add_to_cart", 0)),
                "Purchases": int(latest_events.get("purchase", 0)),
                "Searches": int(latest_events.get("search", 0))
            }
            
            fig = px.pie(
                values=list(event_data.values()),
                names=list(event_data.keys()),
                title="Event Types Distribution (Latest Window)",
                color_discrete_sequence=px.colors.qualitative.Set3
            )
            fig.update_layout(template="plotly_dark")
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No event data available yet...")
    else:
        st.info("Waiting for event data structure...")
else:
    st.info("Waiting for conversion rate data...")

# Recent Data Tables
st.markdown("---")
st.header("📋 Recent Data")

tab1, tab2, tab3 = st.tabs(["Active Users", "Top Products", "Conversion Rates"])

with tab1:
    st.subheader("Recent Active Users Data")
    df_active_recent, _ = read_table_sample(engine, "active_users", limit=20)
    if df_active_recent is not None and not df_active_recent.empty:
        st.dataframe(df_active_recent, use_container_width=True)
    else:
        st.info("No data available yet...")

with tab2:
    st.subheader("Recent Top Products Data")
    df_top_recent, _ = read_table_sample(engine, "top_products", limit=20)
    if df_top_recent is not None and not df_top_recent.empty:
        st.dataframe(df_top_recent, use_container_width=True)
    else:
        st.info("No data available yet...")

with tab3:
    st.subheader("Recent Conversion Rates Data")
    df_conv_recent, _ = read_table_sample(engine, "conversion_rates", limit=20)
    if df_conv_recent is not None and not df_conv_recent.empty:
        st.dataframe(df_conv_recent, use_container_width=True)
    else:
        st.info("No data available yet...")

# Diagnostics + button
with st.expander("Diagnostics / DB info (click to open)"):
    st.write(f"Postgres host: `{PG_HOST}`  port: `{PG_PORT}`  db: `{PG_DB}`")
    st.caption("If you see 'Waiting for new data from Spark...' but spark is running, click 'Run DB diagnostics' below to inspect tables and samples.")
    if st.button("Run DB diagnostics"):
        with st.spinner("Running DB diagnostics..."):
            diag = run_db_diagnostics(engine)
        if diag["errors"]:
            st.error("Diagnostics errors: " + "; ".join(diag["errors"]))
        st.subheader("Tables in public schema")
        if diag["tables"]:
            for t in diag["tables"]:
                st.write(" - " + t)
        else:
            st.write("No tables found in public schema.")

        st.subheader("KPI table checks")
        for tbl, info in diag["results"].items():
            st.markdown(f"**{tbl}**")
            if not info.get("exists", False):
                if "error" in info:
                    st.warning(f"Error accessing table: {info['error']}")
                else:
                    st.info("Table not found.")
                continue
            st.write(f"Row count: {info.get('count', 0)}")
            sample = info.get("sample")
            if isinstance(sample, pd.DataFrame):
                if sample.empty:
                    st.info("Waiting for new data from Spark... (table exists but has no rows)")
                else:
                    st.write("Sample rows:")
                    st.dataframe(sample)
            else:
                st.write("No sample available.")

    # also show the raw connection test
    try:
        with engine.connect() as conn:
            v = conn.execute(text("SELECT version()")).scalar()
            st.caption("DB version: " + str(v))
    except Exception as e:
        st.write("Connection test failed:", str(e))
