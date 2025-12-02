# 🚀 High-Performance Real-time Stock Analytics Pipeline

![Python](https://img.shields.io/badge/Python-3.9%2B-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-orange)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Latest-black)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL-green)
![Redis](https://img.shields.io/badge/Redis-Cache-red)

Dự án xây dựng hệ thống xử lý dữ liệu chứng khoán thời gian thực (Real-time), mô phỏng luồng dữ liệu giao dịch tần suất cao, xử lý tính toán chỉ báo kỹ thuật và hiển thị Dashboard với độ trễ cực thấp.

## 🏗 Kiến Trúc Hệ Thống (Architecture)

Luồng dữ liệu (Data Pipeline) hoạt động như sau:

1.  **Ingestion:** `Python Producer` giả lập dữ liệu Tick (Giá, Khối lượng) và đẩy vào **Apache Kafka Cluster** (định dạng Avro).
2.  **Processing:** **Apache Spark Structured Streaming** đọc dữ liệu từ Kafka, giải mã Avro, tính toán nến (OHLC) theo khung 1 phút (Window Aggregation).
3.  **Storage Layer:**
    * **Hot Path (Redis):** Lưu dữ liệu mới nhất để hiển thị Real-time (< 50ms).
    * **Warm Path (TimescaleDB):** Lưu trữ dữ liệu lịch sử phục vụ phân tích sâu (Historical Analysis).
    * **Cold Path (MinIO):** (Optional) Lưu trữ Data Lake dạng Parquet qua Kafka Connect.
4.  **Serving/Visualization:** **Streamlit Dashboard** đọc dữ liệu song song từ Redis (Live) và TimescaleDB (History) để vẽ biểu đồ nến tương tác.

---

## 🛠 Yêu Cầu Cài Đặt (Prerequisites)

* **OS:** Windows 10/11, Linux, hoặc macOS.
* **Python:** Phiên bản 3.9 (Khuyến nghị để tương thích tốt nhất với Spark 3.5).
* **Docker & Docker Compose:** Để chạy các dịch vụ vệ tinh (Redis, DB, MinIO).
* **Java (JDK):** JDK 8, 11 hoặc 17 (Bắt buộc cho Spark).

---

## 🚀 Hướng Dẫn Cài Đặt (Setup Guide)

### Bước 1: Clone dự án và Cài đặt môi trường Python

```bash
# Clone repo
git clone [https://github.com/your-username/stock-pipeline.git](https://github.com/your-username/stock-pipeline.git)
cd stock-pipeline

# Tạo môi trường ảo (Khuyên dùng Conda để tránh lỗi môi trường trên Windows)
conda create -n spark_env python=3.9 -y
conda activate spark_env

# Cài đặt các thư viện cần thiết
pip install -r requirements.txt





Bước 2: Cấu hình Hadoop trên Windows (BẮT BUỘC)
Để Spark chạy được trên Windows, bạn cần winutils.exe và hadoop.dll.

Tải bộ thư viện Hadoop tại đây.

Tạo thư mục C:\hadoop\bin.

Copy file winutils.exe và hadoop.dll vào thư mục đó.

Copy thêm file hadoop.dll vào C:\Windows\System32 để tránh lỗi UnsatisfiedLinkError.

Bước 3: Khởi động Hạ tầng (Docker)
Chạy các container Redis, TimescaleDB, MinIO:

Bash

docker-compose up -d
Bước 4: Khởi tạo Database
Bạn cần tạo bảng Hypertable trong TimescaleDB để Spark có chỗ ghi dữ liệu.

Truy cập vào container TimescaleDB:

Bash

docker exec -it stock-pipeline-timescaledb-1 psql -U postgres -d stock_db
Chạy lệnh SQL sau:

SQL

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
2. Tạo Bucket MinIO:

Truy cập: http://localhost:9001 (User/Pass: minioadmin)

Tạo Bucket mới tên là: stock-data-lake.

Xin lỗi bạn vì sơ suất này! Bạn nói rất đúng. Trong phiên bản trước mình đã gộp tắt phần Kafka Connect vào bước khởi động hạ tầng mà chưa ghi rõ các lệnh cấu hình (JSON config).

Kafka Connect không tự động chạy, chúng ta phải Gửi lệnh (Deploy) cho nó biết phải lấy data từ đâu và đổ vào đâu.

Dưới đây là file README.md phiên bản ĐẦY ĐỦ NHẤT, bổ sung chi tiết Bước 5: Cấu hình Kafka Connect (kết nối MinIO và TimescaleDB).

Markdown

# 🚀 High-Performance Real-time Stock Analytics Pipeline

![Python](https://img.shields.io/badge/Python-3.9-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-orange)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Latest-black)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL-green)
![MinIO](https://img.shields.io/badge/MinIO-S3_Compatible-red)

Dự án xây dựng hệ thống xử lý dữ liệu chứng khoán thời gian thực (Real-time), mô phỏng luồng dữ liệu giao dịch tần suất cao, xử lý tính toán chỉ báo kỹ thuật và hiển thị Dashboard với độ trễ cực thấp.

## 🏗 Kiến Trúc Hệ Thống (Architecture)

```mermaid
graph TD
    %% --- Styles ---
    classDef source fill:#e1f5fe,stroke:#0288d1,stroke-width:2px;
    classDef ingestion fill:#fff9c4,stroke:#fbc02d,stroke-width:2px;
    classDef processing fill:#e8f5e9,stroke:#388e3c,stroke-width:2px;
    classDef storage_hot fill:#ffebee,stroke:#d32f2f,stroke-width:2px;
    classDef storage_warm fill:#efebe9,stroke:#5d4037,stroke-width:2px;
    classDef visualization fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px;
    classDef user fill:#eceff1,stroke:#455a64,stroke-width:2px;

    subgraph "Data Source"
        Producer[Python Producer<br/>(Mock Ticks, Avro)]:::source
    end

    subgraph "Ingestion Layer"
        Kafka[Apache Kafka Cluster<br/>(Topic: market_ticks)]:::ingestion
        Connect[Kafka Connect Worker]:::ingestion
    end

    subgraph "Processing Layer"
        Spark[Apache Spark<br/>Structured Streaming<br/>(Local Mode)]:::processing
    end

    subgraph "Speed Layer (Hot)"
        Redis[Redis<br/>(Cache, Latest 50 Candles)]:::storage_hot
    end

    subgraph "Batch Layer (Warm & Cold)"
        DB[TimescaleDB<br/>(Historical Data)]:::storage_warm
        MinIO[MinIO / Data Lake<br/>(Raw Parquet Files)]:::storage_warm
    end

    subgraph "Visualization"
        Streamlit[Streamlit Dashboard]:::visualization
    end
    
    User((User)):::user

    %% Connections
    Producer -->|Avro Data| Kafka
    Kafka -->|Stream Data| Spark
    Kafka -->|Sink Raw Data| Connect
    Connect -->|Write Parquet| MinIO
    
    Spark -->|Dual Write| Redis
    Spark -->|Dual Write| DB
    
    Redis -->|Live Query| Streamlit
    DB -->|History Query| Streamlit
    Streamlit --> User
🛠 Yêu Cầu Cài Đặt
OS: Windows 10/11.

Python: 3.9 (Khuyến nghị để tương thích tốt nhất với Spark 3.5 và winutils).

Docker & Docker Compose: Để chạy Redis, TimescaleDB, MinIO, Kafka Connect.

Java (JDK): JDK 8 hoặc 11.

🚀 Hướng Dẫn Cài Đặt (Setup Guide)
Bước 1: Clone dự án và Cài đặt môi trường
Bash

# Clone repo
git clone [https://github.com/your-username/stock-pipeline.git](https://github.com/your-username/stock-pipeline.git)
cd stock-pipeline

# Tạo môi trường ảo (Khuyên dùng Conda)
conda create -n spark_env python=3.9 -y
conda activate spark_env

# Cài đặt thư viện
pip install -r requirements.txt
Bước 2: Cấu hình Hadoop trên Windows (BẮT BUỘC)
Tải winutils.exe và hadoop.dll (bản Hadoop 3.2.2 hoặc 3.3.0).

Copy vào thư mục C:\hadoop\bin.

Quan trọng: Copy file hadoop.dll vào cả C:\Windows\System32.

Bước 3: Khởi động Hạ tầng (Docker)
Bash

docker-compose up -d
Chờ khoảng 2 phút để các service (đặc biệt là Kafka Connect) khởi động hoàn tất.

Bước 4: Khởi tạo Database & MinIO Bucket
1. Tạo bảng TimescaleDB:

Bash

docker exec -it stock-pipeline-timescaledb-1 psql -U postgres -d stock_db
Chạy lệnh SQL:

SQL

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


2. Tạo Bucket MinIO:
Truy cập: http://localhost:9001 (User/Pass: minioadmin)
Tạo Bucket mới tên là: stock-data-lake.



Bước 5: Deploy Kafka Connectors (Quan trọng)
Đây là bước kết nối "ống nước" để dữ liệu tự động chảy từ Kafka sang MinIO.

Kiểm tra Kafka Connect đã sống chưa:
PowerShell
curl http://localhost:8083/


Xóa Connector cũ:
PowerShell
Invoke-RestMethod -Uri "http://localhost:8083/connectors/sink-minio-raw-ticks" -Method Delete


Tạo lại (Chạy lại lệnh bạn vừa báo lỗi):
PowerShell
Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -ContentType "application/json" -InFile "connectors/sink_minio_parquet.json"


Kiểm tra trạng thái:
PowerShell
Invoke-RestMethod -Uri "http://localhost:8083/connectors/sink-minio-raw-ticks/status"
Nếu thấy STATE: RUNNING là thành công.


▶️ Cách Vận Hành (Running the Pipeline)
Để chạy toàn bộ hệ thống, bạn cần mở 3 cửa sổ Terminal riêng biệt:

Terminal 1: Data Producer (Sinh dữ liệu)
Bash

python producer/main.py
Script này sẽ gửi dữ liệu giả lập liên tục vào Kafka Cluster.

Terminal 2: Spark Processor (Xử lý dữ liệu)
Bash

python spark-processor/main.py
Spark sẽ đọc Kafka, tính toán nến 1 phút và ghi vào Redis + TimescaleDB. Chờ đến khi thấy log ✅ Redis Updated / ✅ Database Saved.

Terminal 3: Dashboard (Hiển thị)
Bash

streamlit run dashboard/app.py
Truy cập trình duyệt tại http://localhost:8501 để xem biểu đồ.

📂 Cấu Trúc Thư Mục (Project Structure)
Plaintext

stock-pipeline/
├── connectors/             # Cấu hình Kafka Connect (Sink to MinIO/DB)
├── dashboard/              # Code giao diện Streamlit
│   └── app.py
├── infra/                  # Docker configs (Dockerfile cho Connect)
├── producer/               # Code sinh dữ liệu giả lập
│   ├── main.py
│   └── schemas/            # Avro Schema
├── spark-processor/        # Code xử lý chính (Spark Streaming)
│   └── main.py
├── docker-compose.yml      # Cấu hình hạ tầng Docker
└── requirements.txt        # Danh sách thư viện Python
🔧 Troubleshooting (Sửa lỗi thường gặp)
1. Lỗi Initial job has not accepted any resources

Nguyên nhân: Spark không kết nối được với Cluster hoặc Firewall chặn chiều về.

Cách sửa: Chuyển sang chạy Local Mode bằng cách set SPARK_MASTER = "local[*]" trong spark-processor/main.py.

2. Lỗi Python worker exited unexpectedly

Nguyên nhân: Xung đột phiên bản PySpark và Python trên Windows.

Cách sửa: Đảm bảo dùng Python 3.9 và PySpark 3.5.1. Tránh dùng Python 3.12/3.13 cho Spark cũ.

3. Lỗi StreamlitDuplicateElementId

Cách sửa: Thêm tham số key duy nhất (ví dụ timestamp) vào hàm st.plotly_chart trong vòng lặp.

👨‍💻 Tác giả
Tên: Nguyễn Gia Bảo

MSSV: 2210230

Dự án: Big Data Architecture Final Project