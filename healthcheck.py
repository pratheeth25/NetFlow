import os
import sys
import socket
from pathlib import Path
from dotenv import load_dotenv

env_paths = [Path(".env"), Path("../.env"), Path(__file__).resolve().parent / ".env"]
for p in env_paths:
    if p.exists():
        load_dotenv(p)
        break

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "network-packets")

DB_HOST = os.getenv("POSTGRES_HOST", os.getenv("DB_HOST", "localhost"))
DB_PORT = os.getenv("POSTGRES_PORT", os.getenv("DB_PORT", "5433"))
DB_NAME = os.getenv("POSTGRES_DB", os.getenv("DB_NAME", "traffic"))
DB_USER = os.getenv("POSTGRES_USER", os.getenv("DB_USER", "postgres"))
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", os.getenv("DB_PASSWORD", "postgres"))
INPUT_MODE = os.getenv("INPUT_MODE", "synthetic")

def check_kafka() -> bool:
    print(f"[*] Checking Kafka at {KAFKA_BOOTSTRAP}...")
    try:
        host, port = KAFKA_BOOTSTRAP.split(",")[0].strip().split(":")
        with socket.create_connection((host, int(port)), timeout=3):
            print(f"    [+] Kafka Connection: SUCCESS")
    except Exception as e:
        print(f"    [-] Kafka Connection Failed: {e}")
        return False

    try:
        from kafka.admin import KafkaAdminClient
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, request_timeout_ms=3000)
        topics = admin.list_topics()
        if KAFKA_TOPIC in topics:
            print(f"    [+] Topic '{KAFKA_TOPIC}': FOUND")
        else:
            print(f"    [!] Topic '{KAFKA_TOPIC}': NOT FOUND")
        admin.close()
        return True
    except Exception:
        return True

def check_postgres() -> bool:
    print(f"[*] Checking PostgreSQL at {DB_HOST}:{DB_PORT}/{DB_NAME}...")
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            connect_timeout=3
        )
        cur = conn.cursor()
        cur.execute("SELECT to_regclass('public.packets');")
        table_exists = cur.fetchone()[0] is not None

        if table_exists:
            cur.execute("SELECT COUNT(*), MAX(timestamp) FROM packets;")
            count, latest_ts = cur.fetchone()
            print(f"    [+] PostgreSQL Connection: SUCCESS")
            print(f"    [+] 'packets' Table: FOUND ({count:,} records)")
        else:
            print(f"    [+] PostgreSQL Connection: SUCCESS")
            print(f"    [!] 'packets' Table not created yet.")
        cur.close()
        conn.close()
        return True
    except Exception as e:
        print(f"    [-] PostgreSQL Connection Failed: {e}")
        return False

def main():
    print("=" * 60)
    print("  Network Traffic Analyzer — Health Check")
    print("=" * 60)
    print(f"Input Mode: {INPUT_MODE.upper()}\n")

    kafka_ok = check_kafka()
    print()
    pg_ok = check_postgres()
    print()

    print("=" * 60)
    if kafka_ok and pg_ok:
        print("  STATUS: ALL SERVICES HEALTHY [OK]")
    else:
        print("  STATUS: SERVICES UNREACHABLE [FAIL]")
    print("=" * 60)

if __name__ == "__main__":
    main()
