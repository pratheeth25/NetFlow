import os
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from pathlib import Path

env_paths = [Path(".env"), Path("../.env"), Path(__file__).resolve().parent.parent / ".env"]
for env_path in env_paths:
    if env_path.exists():
        load_dotenv(dotenv_path=env_path)
        break

DB_HOST = os.getenv("POSTGRES_HOST", os.getenv("DB_HOST", "localhost"))
DB_PORT = os.getenv("POSTGRES_PORT", os.getenv("DB_PORT", "5433"))
DB_NAME = os.getenv("POSTGRES_DB", os.getenv("DB_NAME", "traffic"))
DB_USER = os.getenv("POSTGRES_USER", os.getenv("DB_USER", "postgres"))
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", os.getenv("DB_PASSWORD", "postgres"))

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "network-packets")

def get_input_mode() -> str:
    for p in env_paths:
        if p.exists():
            load_dotenv(dotenv_path=p, override=True)
            break
    mode = os.getenv("INPUT_MODE", None)
    synthetic = os.getenv("SYNTHETIC_MODE", None)
    if synthetic and synthetic.lower() == "false":
        return "live"
    return mode.lower() if mode else "synthetic"

def get_db_url() -> str:
    return f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

def get_engine():
    return create_engine(get_db_url(), pool_pre_ping=True)

def check_connection() -> tuple[bool, str, int]:
    try:
        engine = get_engine()
        with engine.connect() as conn:
            result = conn.execute(text("SELECT to_regclass('public.packets');")).scalar()
            if result is None:
                return True, "Connected to PostgreSQL, table not created yet.", 0
            count = conn.execute(text("SELECT COUNT(*) FROM packets;")).scalar() or 0
            return True, f"Connected to PostgreSQL ({count:,} packets).", count
    except Exception as e:
        return False, str(e), 0

def check_kafka_connection() -> tuple[bool, str]:
    import socket
    try:
        parts = KAFKA_BOOTSTRAP_SERVERS.split(",")[0].strip().split(":")
        host = parts[0]
        port = int(parts[1]) if len(parts) > 1 else 9092
        with socket.create_connection((host, port), timeout=2):
            return True, f"Connected ({KAFKA_BOOTSTRAP_SERVERS})"
    except Exception as e:
        return False, f"Unreachable ({e})"

def load_packets(minutes_limit: int | None = None, limit_rows: int = 50000) -> pd.DataFrame:
    engine = get_engine()
    
    query = """
    SELECT 
        id,
        timestamp,
        source_ip::text AS source_ip,
        destination_ip::text AS destination_ip,
        protocol,
        source_port,
        destination_port,
        packet_size,
        communication_pair,
        time_bucket,
        packet_size_category
    FROM packets
    """
    
    if minutes_limit and minutes_limit > 0:
        query += f" WHERE timestamp >= NOW() - INTERVAL '{minutes_limit} minutes'"
        
    query += f" ORDER BY timestamp DESC LIMIT {limit_rows}"

    try:
        df = pd.read_sql(query, engine)
        if not df.empty:
            df["timestamp"] = pd.to_datetime(df["timestamp"])
            df = df.sort_values(by="timestamp", ascending=True).reset_index(drop=True)
            df["ts"] = df["timestamp"]
            df["src_ip"] = df["source_ip"]
            df["dst_ip"] = df["destination_ip"]
            df["src_port"] = df["source_port"]
            df["dst_port"] = df["destination_port"]
        return df
    except Exception as e:
        return pd.DataFrame(columns=[
            "id", "timestamp", "source_ip", "destination_ip", "protocol",
            "source_port", "destination_port", "packet_size",
            "communication_pair", "time_bucket", "packet_size_category",
            "ts", "src_ip", "dst_ip", "src_port", "dst_port"
        ])
