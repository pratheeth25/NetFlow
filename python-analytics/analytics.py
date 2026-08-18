import pandas as pd
import numpy as np

PORT_NAMES = {
    80: "HTTP (80)",
    443: "HTTPS / TLS (443)",
    53: "DNS (53)",
    22: "SSH (22)",
    21: "FTP (21)",
    25: "SMTP (25)",
    110: "POP3 (110)",
    143: "IMAP (143)",
    8080: "HTTP-Alt (8080)",
    8443: "HTTPS-Alt (8443)",
    3306: "MySQL (3306)",
    5432: "PostgreSQL (5432)",
    6379: "Redis (6379)",
    27017: "MongoDB (27017)"
}

def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df

    cleaned = df.copy()
    cleaned["timestamp"] = pd.to_datetime(cleaned["timestamp"])
    cleaned["ts"] = cleaned["timestamp"]
    cleaned["packet_size"] = pd.to_numeric(cleaned["packet_size"], errors="coerce").fillna(0).astype(int)
    cleaned["protocol"] = cleaned["protocol"].fillna("OTHER").str.upper()
    cleaned["source_ip"] = cleaned["source_ip"].fillna("0.0.0.0").astype(str)
    cleaned["destination_ip"] = cleaned["destination_ip"].fillna("0.0.0.0").astype(str)
    cleaned["src_ip"] = cleaned["source_ip"]
    cleaned["dst_ip"] = cleaned["destination_ip"]

    if "communication_pair" not in cleaned.columns or cleaned["communication_pair"].isnull().all():
        cleaned["communication_pair"] = cleaned.apply(
            lambda r: f"{min(r['source_ip'], r['destination_ip'])} <-> {max(r['source_ip'], r['destination_ip'])}",
            axis=1
        )

    if "packet_size_category" not in cleaned.columns or cleaned["packet_size_category"].isnull().all():
        cleaned["packet_size_category"] = cleaned["packet_size"].apply(
            lambda s: "Small (<128B)" if s < 128 else ("Medium (128-1024B)" if s <= 1024 else "Large (>1024B)")
        )

    return cleaned

def get_kpis(df: pd.DataFrame) -> dict:
    if df.empty:
        return {
            "total_packets": 0,
            "total_bytes": 0,
            "total_mb": 0.0,
            "unique_src_ips": 0,
            "unique_dst_ips": 0,
            "unique_total_ips": 0,
            "avg_packet_size": 0,
            "max_packet_size": 0,
            "active_protocols": 0,
            "duration_seconds": 0.0,
            "rate_pps": 0.0,
            "rate_kbps": 0.0,
            "latest_timestamp": "N/A"
        }

    total_packets = len(df)
    total_bytes = int(df["packet_size"].sum())
    total_mb = round(total_bytes / (1024 * 1024), 2)
    
    unique_src = df["source_ip"].nunique()
    unique_dst = df["destination_ip"].nunique()
    all_ips = set(df["source_ip"]).union(set(df["destination_ip"]))
    
    active_protocols = df["protocol"].nunique()
    avg_size = int(df["packet_size"].mean())
    max_size = int(df["packet_size"].max())

    time_span = (df["timestamp"].max() - df["timestamp"].min()).total_seconds()
    time_span = max(time_span, 1.0)

    rate_pps = round(total_packets / time_span, 2)
    rate_kbps = round((total_bytes * 8) / (time_span * 1000), 2)
    latest_ts = df["timestamp"].max().strftime("%Y-%m-%d %H:%M:%S")

    return {
        "total_packets": total_packets,
        "total_bytes": total_bytes,
        "total_mb": total_mb,
        "unique_src_ips": unique_src,
        "unique_dst_ips": unique_dst,
        "unique_total_ips": len(all_ips),
        "avg_packet_size": avg_size,
        "max_packet_size": max_size,
        "active_protocols": active_protocols,
        "duration_seconds": round(time_span, 1),
        "rate_pps": rate_pps,
        "rate_kbps": rate_kbps,
        "latest_timestamp": latest_ts
    }

def get_protocol_distribution(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["protocol", "packets", "total_bytes", "pct_packets"])

    grouped = df.groupby("protocol").agg(
        packets=("id", "count"),
        total_bytes=("packet_size", "sum")
    ).reset_index()

    total_pkts = grouped["packets"].sum()
    grouped["pct_packets"] = (grouped["packets"] / total_pkts * 100).round(2)
    return grouped.sort_values(by="packets", ascending=False).reset_index(drop=True)

def get_top_source_ips(df: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["source_ip", "packets", "total_bytes", "avg_size"])

    top = df.groupby("source_ip").agg(
        packets=("id", "count"),
        total_bytes=("packet_size", "sum"),
        avg_size=("packet_size", "mean")
    ).reset_index()

    top["avg_size"] = top["avg_size"].round(1)
    top = top.sort_values(by="packets", ascending=False).head(n).reset_index(drop=True)
    top["src_ip"] = top["source_ip"]
    return top

def get_top_destination_ips(df: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["destination_ip", "packets", "total_bytes", "avg_size"])

    top = df.groupby("destination_ip").agg(
        packets=("id", "count"),
        total_bytes=("packet_size", "sum"),
        avg_size=("packet_size", "mean")
    ).reset_index()

    top["avg_size"] = top["avg_size"].round(1)
    top = top.sort_values(by="packets", ascending=False).head(n).reset_index(drop=True)
    top["dst_ip"] = top["destination_ip"]
    return top

def get_communication_pairs(df: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    if df.empty or "communication_pair" not in df.columns:
        return pd.DataFrame(columns=["communication_pair", "packets", "total_bytes", "avg_size"])

    top = df.groupby("communication_pair").agg(
        packets=("id", "count"),
        total_bytes=("packet_size", "sum"),
        avg_size=("packet_size", "mean")
    ).reset_index()

    top["avg_size"] = top["avg_size"].round(1)
    top["total_mb"] = (top["total_bytes"] / (1024 * 1024)).round(2)
    return top.sort_values(by="packets", ascending=False).head(n).reset_index(drop=True)

def get_packet_size_categories(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "packet_size_category" not in df.columns:
        return pd.DataFrame(columns=["category", "packets", "total_bytes", "pct"])

    grouped = df.groupby("packet_size_category").agg(
        packets=("id", "count"),
        total_bytes=("packet_size", "sum")
    ).reset_index().rename(columns={"packet_size_category": "category"})

    total_pkts = grouped["packets"].sum()
    grouped["pct"] = (grouped["packets"] / total_pkts * 100).round(2)
    return grouped.sort_values(by="packets", ascending=False).reset_index(drop=True)

def get_top_ports(df: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    col = "destination_port" if "destination_port" in df.columns else "dst_port"
    if df.empty or col not in df.columns:
        return pd.DataFrame(columns=["dst_port", "service", "packets", "total_bytes"])

    port_df = df[df[col].notnull() & (df[col] > 0)].copy()
    if port_df.empty:
        return pd.DataFrame(columns=["dst_port", "service", "packets", "total_bytes"])

    port_df["dst_port"] = port_df[col].astype(int)

    top = port_df.groupby("dst_port").agg(
        packets=("id", "count"),
        total_bytes=("packet_size", "sum")
    ).reset_index()

    top["service"] = top["dst_port"].map(lambda p: PORT_NAMES.get(p, f"Port {p}"))
    top = top.sort_values(by="packets", ascending=False).head(n).reset_index(drop=True)
    return top[["dst_port", "service", "packets", "total_bytes"]]

def get_traffic_over_time(df: pd.DataFrame, freq: str = "5s") -> pd.DataFrame:
    if df.empty or len(df) < 2:
        return pd.DataFrame(columns=["timestamp", "packets", "bytes", "kb"])

    time_df = df.set_index("timestamp")
    resampled = time_df.resample(freq).agg(
        packets=("id", "count"),
        bytes=("packet_size", "sum")
    ).reset_index()

    resampled["kb"] = (resampled["bytes"] / 1024).round(2)
    return resampled
