# High-Performance Real-time Stock Analytics Pipeline

![Python](https://img.shields.io/badge/Python-3.9%2B-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-orange)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Latest-black)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL-green)
![Redis](https://img.shields.io/badge/Redis-Cache-red)
![MinIO](https://img.shields.io/badge/MinIO-S3_Compatible-yellow)

A real-time stock data processing system that simulates high-frequency trading data streams, calculates technical indicators, and displays a low-latency dashboard.

---

## System Architecture

<!-- Add architecture diagram here -->
![System Architecture](images/architecture.png)

The data pipeline operates as follows:

1. **Ingestion:** `Python Producer` simulates Tick data (Price, Volume) and pushes to **Apache Kafka Cluster** (Avro format).
2. **Processing:** **Apache Spark Structured Streaming** reads data from Kafka, decodes Avro, calculates OHLC candles with 1-minute window aggregation.
3. **Storage Layer:**
   - **Hot Path (Redis):** Stores latest data for Real-time display (< 50ms latency).
   - **Warm Path (TimescaleDB):** Stores historical data for deep analysis.
   - **Cold Path (MinIO):** (Optional) Data Lake storage in Parquet format via Kafka Connect.
4. **Serving/Visualization:** **Streamlit Dashboard** reads data from both Redis (Live) and TimescaleDB (History) to render interactive candlestick charts.

---

## Prerequisites

- **OS:** Windows 10/11, Linux, or macOS
- **Python:** Version 3.9 (Recommended for best compatibility with Spark 3.5)
- **Docker & Docker Compose:** To run satellite services (Redis, DB, MinIO)
- **Java (JDK):** JDK 8, 11 or 17 (Required for Spark)

---

## Setup Guide

### Step 1: Clone Project and Setup Python Environment

```bash
# Clone repo
git clone https://github.com/your-username/stock-pipeline.git
cd stock-pipeline

# Create virtual environment (Conda recommended to avoid environment issues on Windows)
conda create -n spark_env python=3.9 -y
conda activate spark_env

# Install required libraries
pip install -r requirements.txt
```

### Step 2: Configure Hadoop on Windows (REQUIRED)

To run Spark on Windows, you need `winutils.exe` and `hadoop.dll`.

1. Download Hadoop binaries (version 3.2.2 or 3.3.0) from [here](https://github.com/steveloughran/winutils).
2. Create folder `C:\hadoop\bin`.
3. Copy `winutils.exe` and `hadoop.dll` to that folder.
4. **Important:** Also copy `hadoop.dll` to `C:\Windows\System32` to avoid `UnsatisfiedLinkError`.

### Step 3: Start Infrastructure (Docker)

Run containers for Redis, TimescaleDB, MinIO, Kafka:

```bash
docker-compose up -d
```

Wait about 2 minutes for all services (especially Kafka Connect) to fully start.

<!-- Add screenshot of running Docker containers -->
![Docker Containers](images/docker-containers.png)

### Step 4: Initialize Database & MinIO Bucket

#### 1. Create TimescaleDB Table

Access the TimescaleDB container:

```bash
docker exec -it stock-pipeline-timescaledb-1 psql -U postgres -d stock_db
```

Run the following SQL:

```sql
CREATE TABLE market_candles (
    time        TIMESTAMPTZ       NOT NULL,
    symbol      TEXT              NOT NULL,
    open        DOUBLE PRECISION  NULL,
    high        DOUBLE PRECISION  NULL,
    low         DOUBLE PRECISION  NULL,
    close       DOUBLE PRECISION  NULL,
    volume      INT               NULL
);
SELECT create_hypertable('market_candles', 'time');
\q
```

#### 2. Create MinIO Bucket

- Access: http://localhost:9001 (User/Pass: `minioadmin`)
- Create a new bucket named: `stock-data-lake`

<!-- Add screenshot of MinIO Console -->
![MinIO Console](images/minio-console.png)

### Step 5: Deploy Kafka Connectors (Important)

This step sets up the "pipeline" for data to automatically flow from Kafka to MinIO.

**Check if Kafka Connect is running:**

```powershell
curl http://localhost:8083/
```

**Delete old Connector (if exists):**

```powershell
Invoke-RestMethod -Uri "http://localhost:8083/connectors/sink-minio-raw-ticks" -Method Delete
```

**Create new Connector:**

```powershell
Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -ContentType "application/json" -InFile "connectors/sink_minio_parquet.json"
```

**Check status:**

```powershell
Invoke-RestMethod -Uri "http://localhost:8083/connectors/sink-minio-raw-ticks/status"
```

If you see `STATE: RUNNING`, it's successful.

---

## Running the Pipeline

To run the entire system, you need to open **3 separate Terminal windows**:

### Terminal 1: Data Producer

```bash
python producer/main.py
```

This script continuously sends simulated data to the Kafka Cluster.



### Terminal 2: Spark Processor

```bash
python spark-processor/main.py
```

Spark will read from Kafka, calculate 1-minute candles, and write to Redis + TimescaleDB. Wait until you see logs like `Redis Updated` / `Database Saved`.

<!-- Add screenshot of Spark Processor running -->
![Spark Processor Running](images/spark-processor-running.png)

### Terminal 3: Dashboard

```bash
streamlit run dashboard/app.py
```

Access the browser at http://localhost:8501 to view charts.

<!-- Add screenshot of Dashboard -->
![Dashboard](images/dashboard.png)

---

## Project Structure

```
stock-pipeline/
├── connectors/             # Kafka Connect configs (Sink to MinIO/DB)
├── dashboard/              # Streamlit UI code
│   └── app.py
├── infra/                  # Docker configs (Dockerfile for Connect)
├── producer/               # Data simulation code
│   ├── main.py
│   └── schemas/            # Avro Schema
├── spark-processor/        # Main processing code (Spark Streaming)
│   └── main.py
├── docker-compose.yml      # Docker infrastructure config
└── requirements.txt        # Python dependencies
```

---

## Troubleshooting

### 1. Error: `Initial job has not accepted any resources`

- **Cause:** Spark cannot connect to Cluster or Firewall blocks incoming connections.
- **Solution:** Switch to Local Mode by setting `SPARK_MASTER = "local[*]"` in `spark-processor/main.py`.

### 2. Error: `Python worker exited unexpectedly`

- **Cause:** Version conflict between PySpark and Python on Windows.
- **Solution:** Ensure using Python 3.9 and PySpark 3.5.1. Avoid Python 3.12/3.13 for older Spark versions.

### 3. Error: `StreamlitDuplicateElementId`

- **Solution:** Add a unique `key` parameter (e.g., timestamp) to `st.plotly_chart` in the loop.

---


---

## Author

- **Name:** Nguyen Gia Bao
- **Student ID:** 2210230
- **Project:** Big Data Architecture Final Project
