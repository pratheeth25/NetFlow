import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import time
from db_reader import load_packets, check_connection, check_kafka_connection, get_input_mode, DB_HOST, DB_PORT, DB_NAME, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
import analytics

st.set_page_config(
    page_title="Network Traffic Analyzer",
    page_icon="📡",
    layout="wide",
    initial_sidebar_state="expanded"
)

st.markdown("""
<style>
    .metric-card {
        background-color: #f8f9fa;
        border-radius: 10px;
        padding: 15px;
        box-shadow: 0 2px 4px rgba(0,0,0,0.05);
        border: 1px solid #e9ecef;
    }
    .stMetric label {
        font-size: 0.85rem !important;
        color: #6c757d !important;
    }
</style>
""", unsafe_allow_html=True)

st.sidebar.title("Pipeline Status")

current_mode = get_input_mode()

is_kafka_up, kafka_msg = check_kafka_connection()
if is_kafka_up:
    st.sidebar.success(f"Kafka: Active\n`{KAFKA_BOOTSTRAP_SERVERS}` | Topic: `{KAFKA_TOPIC}`")
else:
    st.sidebar.warning(f"Kafka: {kafka_msg}")

is_db_up, db_msg, total_db_count = check_connection()
if is_db_up:
    st.sidebar.success(f"PostgreSQL: Connected\n`{DB_HOST}:{DB_PORT}/{DB_NAME}`\n({total_db_count:,} total records)")
else:
    st.sidebar.error(f"PostgreSQL: Disconnected\n`{db_msg}`")

st.sidebar.info(f"Data Source: `{current_mode.upper()}`")

st.sidebar.divider()
st.sidebar.subheader("Filters & Controls")

time_filter_options = {
    "Last 5 minutes": 5,
    "Last 15 minutes": 15,
    "Last 1 hour": 60,
    "Last 24 hours": 1440,
    "All Available Data": None
}
selected_time_label = st.sidebar.selectbox("Time Window", list(time_filter_options.keys()), index=0)
minutes_limit = time_filter_options[selected_time_label]

limit_rows = st.sidebar.slider("Max Packets to Load", min_value=1000, max_value=50000, value=10000, step=1000)

auto_refresh = st.sidebar.checkbox("Auto-Refresh", value=True)
refresh_interval = st.sidebar.slider("Refresh Interval (seconds)", min_value=2, max_value=30, value=4, disabled=not auto_refresh)

if st.sidebar.button("Refresh Now", use_container_width=True):
    st.rerun()

col_title, col_status = st.columns([3, 1])
with col_title:
    st.title("Network Traffic Analyzer")
    st.caption("Real-Time Ingestion • Stream ETL • PostgreSQL Analytics")

with col_status:
    st.write("")
    if auto_refresh:
        st.info(f"Live Refresh: Every {refresh_interval}s")

raw_df = load_packets(minutes_limit=minutes_limit, limit_rows=limit_rows)
df = analytics.clean_data(raw_df)
kpis = analytics.get_kpis(df)

if df.empty:
    st.warning("No packet records found for the selected time window.")
    st.info(f"Database status: {db_msg}")
    if auto_refresh:
        time.sleep(refresh_interval)
        st.rerun()
    st.stop()

m1, m2, m3, m4, m5, m6, m7 = st.columns(7)
m1.metric("Packets", f"{kpis['total_packets']:,}")
m2.metric("Volume", f"{kpis['total_mb']} MB")
m3.metric("Packet Rate", f"{kpis['rate_pps']} pps")
m4.metric("Throughput", f"{kpis['rate_kbps']} Kbps")
m5.metric("Unique Hosts", f"{kpis['unique_total_ips']}")
m6.metric("Protocols", f"{kpis['active_protocols']}")
m7.metric("Latest Packet", kpis['latest_timestamp'].split(" ")[-1])

st.divider()

col_proto, col_timeline = st.columns([1, 2])

with col_proto:
    st.subheader("Protocol Distribution")
    proto_df = analytics.get_protocol_distribution(df)
    if not proto_df.empty:
        fig_proto = px.pie(
            proto_df, 
            values="packets", 
            names="protocol",
            hole=0.45,
            color_discrete_sequence=px.colors.qualitative.Prism
        )
        fig_proto.update_layout(
            margin=dict(l=10, r=10, t=10, b=10),
            legend=dict(orientation="h", yanchor="bottom", y=-0.2, xanchor="center", x=0.5),
            height=320
        )
        st.plotly_chart(fig_proto, use_container_width=True)

with col_timeline:
    st.subheader("Throughput Over Time")
    time_df = analytics.get_traffic_over_time(df, freq="5s" if len(df) < 5000 else "15s")
    if not time_df.empty:
        fig_timeline = go.Figure()
        fig_timeline.add_trace(go.Scatter(
            x=time_df["timestamp"],
            y=time_df["packets"],
            mode="lines+markers",
            name="Packets / interval",
            line=dict(color="#2b8cbe", width=2)
        ))
        fig_timeline.add_trace(go.Bar(
            x=time_df["timestamp"],
            y=time_df["kb"],
            name="Volume (KB)",
            yaxis="y2",
            opacity=0.3,
            marker_color="#a6bddb"
        ))
        fig_timeline.update_layout(
            height=320,
            margin=dict(l=10, r=10, t=10, b=10),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            yaxis=dict(title="Packet Count"),
            yaxis2=dict(title="Volume (KB)", overlaying="y", side="right", showgrid=False)
        )
        st.plotly_chart(fig_timeline, use_container_width=True)

col_pairs, col_sizes = st.columns([2, 1])

with col_pairs:
    st.subheader("Top Communication Pairs")
    top_pairs = analytics.get_communication_pairs(df, n=6)
    if not top_pairs.empty:
        fig_pairs = px.bar(
            top_pairs,
            x="packets",
            y="communication_pair",
            orientation="h",
            text="packets",
            color_discrete_sequence=["#756bb1"]
        )
        fig_pairs.update_layout(
            yaxis=dict(autorange="reversed", title=""),
            xaxis=dict(title="Packets"),
            margin=dict(l=10, r=10, t=10, b=10),
            height=280
        )
        st.plotly_chart(fig_pairs, use_container_width=True)

with col_sizes:
    st.subheader("Packet Size Categories")
    size_df = analytics.get_packet_size_categories(df)
    if not size_df.empty:
        fig_sizes = px.pie(
            size_df,
            values="packets",
            names="category",
            color="category",
            color_discrete_map={
                "Small (<128B)": "#6baed6",
                "Medium (128-1024B)": "#3182bd",
                "Large (>1024B)": "#08519c"
            }
        )
        fig_sizes.update_layout(
            margin=dict(l=10, r=10, t=10, b=10),
            legend=dict(orientation="h", yanchor="bottom", y=-0.2, xanchor="center", x=0.5),
            height=280
        )
        st.plotly_chart(fig_sizes, use_container_width=True)

col_src, col_dst, col_port = st.columns(3)

with col_src:
    st.subheader("Top Source IPs")
    top_src = analytics.get_top_source_ips(df, n=6)
    if not top_src.empty:
        fig_src = px.bar(
            top_src,
            x="packets",
            y="source_ip",
            orientation="h",
            text="packets",
            color_discrete_sequence=["#3182bd"]
        )
        fig_src.update_layout(
            yaxis=dict(autorange="reversed", title=""),
            xaxis=dict(title="Packets"),
            margin=dict(l=10, r=10, t=10, b=10),
            height=260
        )
        st.plotly_chart(fig_src, use_container_width=True)

with col_dst:
    st.subheader("Top Destination IPs")
    top_dst = analytics.get_top_destination_ips(df, n=6)
    if not top_dst.empty:
        fig_dst = px.bar(
            top_dst,
            x="packets",
            y="destination_ip",
            orientation="h",
            text="packets",
            color_discrete_sequence=["#e6550d"]
        )
        fig_dst.update_layout(
            yaxis=dict(autorange="reversed", title=""),
            xaxis=dict(title="Packets"),
            margin=dict(l=10, r=10, t=10, b=10),
            height=260
        )
        st.plotly_chart(fig_dst, use_container_width=True)

with col_port:
    st.subheader("Top Destination Ports")
    top_ports = analytics.get_top_ports(df, n=6)
    if not top_ports.empty:
        fig_ports = px.bar(
            top_ports,
            x="packets",
            y="service",
            orientation="h",
            text="packets",
            color_discrete_sequence=["#31a354"]
        )
        fig_ports.update_layout(
            yaxis=dict(autorange="reversed", title=""),
            xaxis=dict(title="Packets"),
            margin=dict(l=10, r=10, t=10, b=10),
            height=260
        )
        st.plotly_chart(fig_ports, use_container_width=True)

st.divider()
st.subheader("Live Packet Stream")

filter_col1, filter_col2 = st.columns([1, 3])
with filter_col1:
    proto_filter = st.multiselect("Filter by Protocol", options=df["protocol"].unique(), default=[])

filtered_df = df
if proto_filter:
    filtered_df = filtered_df[filtered_df["protocol"].isin(proto_filter)]

display_df = filtered_df.sort_values(by="timestamp", ascending=False).head(100).copy()
display_df["timestamp"] = display_df["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S.%f").str[:-3]

columns_to_show = [
    "id", "timestamp", "source_ip", "source_port", "destination_ip", "destination_port",
    "protocol", "packet_size", "communication_pair", "packet_size_category"
]
available_cols = [c for c in columns_to_show if c in display_df.columns]

st.dataframe(
    display_df[available_cols],
    use_container_width=True,
    hide_index=True
)

if auto_refresh:
    time.sleep(refresh_interval)
    st.rerun()
