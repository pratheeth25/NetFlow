# Network Traffic Analyzer

A network packet analysis pipeline that captures packet metadata, streams events through Apache Kafka, processes and enriches records via an ETL consumer into PostgreSQL, and serves real-time analytics in a Streamlit dashboard.

---

## Architecture

- **Data Sources**: Synthetic generator, Live Pcap4J capture, or offline PCAP/PCAPNG files.
- **Message Broker**: Apache Kafka (Topic: `network-packets`).
- **Processing Layer**: Java ETL Consumer (validation, normalization, derived attributes, batch JDBC insert).
- **Storage**: PostgreSQL (`packets` table).
- **Analytics & Dashboard**: Python, Pandas, Plotly, Streamlit.

---

## Prerequisites

- Docker & Docker Compose
- Java 17+
- Python 3.9+
- Npcap (for live packet capture on Windows)

---

## Quick Start

### 1. Start Infrastructure
```bash
docker-compose up -d
```

### 2. Verify Health
```bash
python healthcheck.py
```

### 3. Run Java Capture & ETL
```bash
cd java-capture
.\mvn.cmd exec:java
```

### 4. Run Streamlit Dashboard
```bash
cd python-analytics
pip install -r requirements.txt
streamlit run dashboard.py
```

Open `http://localhost:8501`.

---

## Configuration (`.env`)

Copy `.env.example` to `.env` to customize settings:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `network-packets` | Kafka topic name |
| `POSTGRES_HOST` | `localhost` | PostgreSQL host |
| `POSTGRES_PORT` | `5433` | PostgreSQL port |
| `POSTGRES_DB` | `traffic` | Database name |
| `POSTGRES_USER` | `postgres` | Database username |
| `POSTGRES_PASSWORD` | `postgres` | Database password |
| `INPUT_MODE` | `synthetic` | `synthetic`, `live`, or `pcap_file` |
| `CAPTURE_INTERFACE` | `Wi-Fi` | Network interface name or IP for live capture |
| `PCAP_FILE_PATH` | `samples/sample_traffic.pcap` | File path for offline PCAP replay |
| `BATCH_SIZE` | `50` | Database batch insert size |
| `FLUSH_INTERVAL_MS` | `1000` | Database flush interval in milliseconds |
