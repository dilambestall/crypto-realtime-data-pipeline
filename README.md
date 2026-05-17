# Crypto Real-Time Data Pipeline

## 1. Overview

This project builds a data engineering pipeline for cryptocurrency-related data, focusing on real-time ingestion, streaming, data storage, transformation, orchestration, data quality, and BI-ready analytics datasets.

The main goal of the project is to simulate a real-world Data Engineering pipeline that collects crypto market data, streams it through Kafka, stores raw and processed data, transforms it through different data layers, validates data quality, and prepares analytical datasets for dashboard reporting.

This project is currently under active development.

---

## 2. Current Implementation Status

The currently implemented components are:

- Binance WebSocket producer for real-time BTC/USDT trade data
- Kafka and Zookeeper local setup with Docker Compose
- Kafka topic for crypto trade streaming
- Basic Kafka consumer for reading trade messages
- Snowflake consumer for inserting trade data into a raw table
- Raw JSONL consumer for saving Kafka messages to local disk

Current implemented flow:

```text
Binance WebSocket API
        |
        v
Python Producer
        |
        v
Kafka Topic: crypto_trades
        |
        v
Kafka Consumer
        |
        v
Console Output / Snowflake TRADES table / Local JSONL files
```

The remaining components such as PostgreSQL, dbt, Airflow, MinIO, PySpark, Delta Lake, Soda, SQLFluff, GitHub Actions, and BI dashboards are planned for later phases.

---

## 3. Tech Stack

### Current Tech Stack

The project currently uses:

- Python
- Docker
- Kafka
- Zookeeper
- Binance WebSocket API
- Snowflake
- Git & GitHub

### Planned / Extended Tech Stack

The project is planned to include:

- PostgreSQL
- Apache Airflow
- dbt Core
- SQL
- MinIO
- PySpark
- Databricks Free Edition
- Delta Lake
- Soda Core
- SQLFluff
- GitHub Actions
- Metabase or Power BI

---

## 4. Current Workflow

At the current stage, the implemented working pipeline is:

```text
Binance WebSocket API
        |
        v
Python Producer
        |
        v
Kafka Topic: crypto_trades
        |
        v
Kafka Consumer
        |
        v
Console Output / Snowflake TRADES table
```

The producer connects to the Binance WebSocket stream, receives real-time BTC/USDT trade messages, extracts key fields, and sends them to a Kafka topic.

The consumer reads messages from Kafka and can either print them to the console, insert them into a Snowflake raw table, or write local JSONL files.

---

## 5. Future End-to-End Workflow

The future version of the project is designed as a full real-time crypto data pipeline.

```text
Binance WebSocket API
        |
        v
Python Producer
        |
        v
Kafka
        |
        v
MinIO / Raw Storage
        |
        v
PySpark / Databricks
        |
        v
Delta Lake
        |
        v
PostgreSQL / Snowflake
        |
        v
dbt Core
        |
        v
Soda Data Quality Checks
        |
        v
Metabase / Power BI Dashboard
```

Airflow will be used as the orchestration layer.

```text
Airflow
  ├── Schedule ingestion jobs
  ├── Trigger Python producer
  ├── Monitor Kafka-related tasks
  ├── Trigger PySpark / Databricks jobs
  ├── Load processed data to PostgreSQL or Snowflake
  ├── Run dbt models
  ├── Run dbt tests
  ├── Run Soda data quality checks
  └── Monitor pipeline status
```

GitHub Actions will be used as the CI layer.

```text
GitHub Actions
  ├── Run dbt compile
  ├── Run dbt test
  ├── Run SQLFluff
  └── Validate project before merging or deployment
```

---

## 6. Architecture

### Current Architecture

```text
Binance WebSocket API
        |
        v
Python Producer
        |
        v
Kafka Topic: crypto_trades
        |
        v
Kafka Consumer
        |
        v
Snowflake Raw Table
```

### Future Architecture

```text
Binance WebSocket API
        |
        v
Python Producer
        |
        v
Kafka Topic: crypto_prices_raw / crypto_trades_raw
        |
        v
MinIO Raw Storage
        |
        v
PySpark / Databricks Processing
        |
        v
Delta Lake Tables
        |
        v
PostgreSQL / Snowflake Data Warehouse
        |
        v
dbt Transformations
        |
        v
Soda Data Quality Checks
        |
        v
BI Dashboard
```

---

## 7. Tool Roles

| Tool | Role in This Project |
|---|---|
| Python | Write ingestion scripts, producer scripts, consumer scripts, and utility scripts |
| Binance WebSocket API | Provide real-time cryptocurrency market data |
| Kafka | Stream real-time crypto data from producer to consumers |
| Zookeeper | Coordinate Kafka broker services in the current local setup |
| Snowflake | Store raw crypto trade data and support future analytics warehouse workflows |
| MinIO | Store raw JSON or Parquet data locally like an S3-compatible object storage |
| PySpark | Process large or streaming crypto data |
| Databricks | Run PySpark notebooks and explore Spark / Delta Lake workflows |
| Delta Lake | Store processed data in a lakehouse-style table format |
| PostgreSQL | Local database option for development and dbt transformations |
| dbt Core | Build staging, intermediate, and mart models using SQL |
| Airflow | Orchestrate and monitor pipeline tasks |
| Soda Core | Run data quality checks |
| SQLFluff | Lint and format SQL/dbt code |
| GitHub Actions | Automate CI checks when pushing code |
| Metabase / Power BI | Build BI dashboards and visualize crypto KPIs |
| Docker | Run local services consistently |
| Git & GitHub | Version control and project management |

---

## 8. Folder Structure

Current structure:

```text
crypto-realtime-data-pipeline/
│
├── consumer/
│   ├── kafka_consumer.py
│   ├── kafka_to_snowflake.py
│   └── kafka_to_raw_json.py
│
├── producer/
│   └── binance_producer.py
│
├── dbt/
│
├── airflow/
│
├── spark/
│
├── docker-compose.yml
├── requirements.txt
├── README.md
└── .gitignore
```

Planned structure:

```text
crypto-realtime-data-pipeline/
│
├── airflow/
│   └── dags/
│       └── dbt_dag.py
│
├── bi/
│   └── cleaned_data/
│
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   │
│   ├── dbt_project.yml
│   └── packages.yml
│
├── ingestion/
│   ├── producers/
│   └── consumers/
│
├── spark/
│   └── jobs/
│
├── data_quality/
│   └── soda/
│
├── sql/
│   └── snowflake/
│
├── .github/
│   └── workflows/
│
├── docker-compose.yml
├── requirements.txt
├── README.md
└── .gitignore
```

Note: Some folders are part of the planned project structure and will be implemented in later phases.

---

## 9. What Has Been Done So Far

### 9.1 Project Setup

The base project structure has been created with folders for producer scripts, consumer scripts, future dbt models, future Airflow DAGs, and future Spark jobs.

### 9.2 Docker Environment

Docker Compose has been added to run the local Kafka environment.

The current Docker setup includes:

- Zookeeper
- Kafka

### 9.3 Binance WebSocket Producer

A Python producer has been implemented to connect to the Binance WebSocket API and stream real-time BTC/USDT trade data.

The producer extracts:

- Symbol
- Price
- Quantity
- Trade timestamp

The extracted trade messages are sent to Kafka topic `crypto_trades`.

### 9.4 Kafka Consumer

A basic Kafka consumer has been implemented to read trade messages from the `crypto_trades` topic and print them to the console.

### 9.5 Snowflake Consumer

A Snowflake consumer has been implemented to read messages from Kafka and insert trade data into a Snowflake table.

The current target table is:

```text
TRADES
```

### 9.6 Raw JSONL Local Consumer

A raw JSONL consumer has been implemented to read Kafka messages from the `crypto_trades` topic and write them to local partitioned JSONL files.

The default output location is:

```text
data/raw/symbol=btcusdt/date=YYYY-MM-DD/trades_YYYY-MM-DD_HH.jsonl
```

Each Kafka message is written as one JSON object per line. The output folder is ignored by Git because it contains generated raw data.

---

## 10. Current Features

The project currently supports:

- Local Kafka environment with Docker
- Real-time BTC/USDT trade ingestion from Binance WebSocket
- Kafka producer for publishing trade data
- Kafka consumer for reading trade data
- Snowflake consumer for loading trade data into a raw table
- Raw JSONL consumer for storing raw trade messages on disk
- Python dependency management through `requirements.txt`
- GitHub-based version control

---

## 11. Current Limitations

Some parts are still under development:

- Producer and consumer configuration is still mostly hard-coded
- Snowflake table creation SQL is not included yet
- MinIO raw storage layer is not implemented yet
- PostgreSQL warehouse option is not implemented yet
- dbt project and models are not implemented yet
- Airflow orchestration is not implemented yet
- PySpark / Databricks processing is not implemented yet
- Delta Lake tables are not implemented yet
- Soda data quality checks are not implemented yet
- SQLFluff and GitHub Actions CI are not implemented yet
- BI dashboard configuration is not included yet
- Full ingestion → streaming → processing → warehouse → dbt → BI orchestration is not completed yet

---

## 12. Planned Data Layers

The project is designed to follow a layered data architecture.

```text
Raw Layer
        |
        v
Bronze Layer
        |
        v
Silver Layer
        |
        v
Gold / Marts Layer
        |
        v
BI Dashboard
```

### Raw Layer

Stores the original data from Binance WebSocket API.

Example data format:

```text
Raw JSON crypto messages
```

### Bronze Layer

Stores lightly processed data with basic schema and metadata.

Example tables:

```text
bronze_crypto_prices
bronze_crypto_trades
```

### Silver Layer

Stores cleaned and standardized data.

Example tables:

```text
silver_crypto_prices
silver_crypto_trades
```

### Gold / Marts Layer

Stores business-ready analytical tables.

Example tables:

```text
mart_crypto_price_summary
mart_symbol_performance
mart_volume_trend
mart_crypto_kpi
```

---

## 13. Planned dbt Models

The dbt project will be organized into the following layers:

```text
dbt/models/
│
├── staging/
│   └── stg_crypto_trades.sql
│
├── intermediate/
│   └── int_trades_by_minute.sql
│
└── marts/
    ├── mart_crypto_kpi.sql
    ├── mart_symbol_performance.sql
    └── mart_volume_trend.sql
```

Example dbt model purposes:

| Model | Purpose |
|---|---|
| `stg_crypto_trades` | Clean raw crypto trade data |
| `int_trades_by_minute` | Aggregate trade data by minute |
| `mart_crypto_kpi` | Prepare main crypto KPI metrics |
| `mart_symbol_performance` | Compare performance between crypto symbols |
| `mart_volume_trend` | Analyze trading volume over time |

---

## 14. Planned Data Quality Checks

The project will use both dbt tests and Soda Core for data quality validation.

### dbt Tests

Planned dbt tests:

- `not_null`
- `unique`
- `accepted_values`
- `dbt_utils.unique_combination_of_columns`

### Soda Checks

Planned Soda checks:

- `symbol` must not be null
- `price` must be greater than 0
- `quantity` must not be negative
- `trade_time` must not be null
- row count must be greater than 0
- duplicate records should be detected

Example checks:

```text
checks for crypto_trades:
  - row_count > 0
  - missing_count(symbol) = 0
  - missing_count(trade_time) = 0
  - min(price) > 0
  - min(quantity) >= 0
```

---

## 15. Planned BI Dashboard

The BI dashboard will focus on cryptocurrency market analytics.

Planned dashboard pages:

### Page 1: Market Overview

- Latest price
- Total trading volume
- Number of tracked symbols
- Price change percentage
- Highest and lowest price

### Page 2: Price Trend Analysis

- Price trend by symbol
- Moving average price
- Price volatility
- Symbol comparison

### Page 3: Volume Analysis

- Volume trend over time
- Volume by symbol
- High-volume periods
- Market activity overview

### Page 4: Data Pipeline Monitoring

- Last data refresh time
- Number of records processed
- Data quality status
- Pipeline task status

---

## 16. How to Run the Current Project

### Step 1: Clone the repository

```bash
git clone <repository-url>
cd crypto-realtime-data-pipeline
```

### Step 2: Create and activate a virtual environment

```bash
python -m venv venv
```

On Windows:

```bash
venv\Scripts\activate
```

On macOS / Linux:

```bash
source venv/bin/activate
```

### Step 3: Install Python dependencies

```bash
pip install -r requirements.txt
```

### Step 4: Start Kafka services

```bash
docker compose up -d
```

### Step 5: Run the Binance producer

```bash
python producer/binance_producer.py
```

### Step 6: Run the basic Kafka consumer

Open another terminal and run:

```bash
python consumer/kafka_consumer.py
```

### Optional Step 7: Run the Snowflake consumer

Before running the Snowflake consumer, create a `.env` file with Snowflake credentials.

```bash
python consumer/kafka_to_snowflake.py
```

### Optional Step 8: Run the raw JSONL local consumer

Open another terminal and run:

```bash
python consumer/kafka_to_raw_json.py
```

By default, JSONL files are written under:

```text
data/raw/
```

---

## 17. Development Roadmap

### Phase 1: Current Real-Time Ingestion Pipeline

Status: In progress

```text
Binance WebSocket API
        |
        v
Python Producer
        |
        v
Kafka
        |
        v
Console Consumer / Snowflake Consumer
```

Tasks:

- Set up Docker environment for Kafka
- Connect to Binance WebSocket API
- Stream BTC/USDT trade data
- Send trade data to Kafka
- Build basic Kafka consumer
- Build Snowflake loading consumer
- Build raw JSONL local consumer
- Add `.env.example`
- Add Snowflake table creation SQL
- Improve logging and error handling

### Phase 2: Raw Storage Layer

Status: Planned

```text
Kafka
        |
        v
Raw JSON / MinIO Storage
```

Tasks:

- Save raw Kafka messages as JSONL files
- Organize raw data by date and symbol
- Add MinIO to Docker Compose
- Store raw JSON or Parquet files in MinIO

### Phase 3: PySpark / Databricks Processing

Status: Planned

```text
Kafka / MinIO
        |
        v
PySpark / Databricks
        |
        v
Delta Lake
```

Tasks:

- Write PySpark transformation jobs
- Clean streaming or batch crypto data
- Create Delta Lake tables
- Explore Databricks notebooks
- Use Spark Structured Streaming if needed

### Phase 4: PostgreSQL / Snowflake Warehouse

Status: Planned

```text
Raw / Processed Data
        |
        v
PostgreSQL / Snowflake
```

Tasks:

- Load processed data into PostgreSQL or Snowflake
- Create warehouse schemas
- Prepare tables for dbt transformations
- Compare local warehouse and cloud warehouse workflow

### Phase 5: dbt on Warehouse

Status: Planned

```text
PostgreSQL / Snowflake
        |
        v
dbt staging
        |
        v
dbt intermediate
        |
        v
dbt marts
```

Tasks:

- Build dbt staging models
- Build dbt intermediate models
- Build dbt marts
- Add dbt documentation
- Add dbt tests

### Phase 6: Airflow Orchestration

Status: Planned

```text
Airflow
        |
        v
Run pipeline tasks
```

Tasks:

- Add Airflow Docker setup
- Create DAG for dbt runs
- Create DAG for data quality checks
- Add basic pipeline monitoring

### Phase 7: Data Quality with Soda

Status: Planned

```text
Warehouse Tables
        |
        v
Soda Data Quality Checks
```

Tasks:

- Add Soda Core
- Define data quality rules
- Run checks through Airflow
- Store or log check results

### Phase 8: BI Dashboard

Status: Planned

```text
dbt marts
        |
        v
Metabase / Power BI
```

Tasks:

- Connect BI tool to warehouse or cleaned data
- Build market overview dashboard
- Build price trend dashboard
- Build volume analysis dashboard
- Add pipeline monitoring dashboard

### Phase 9: CI/CD

Status: Planned

```text
GitHub Push
        |
        v
GitHub Actions
        |
        v
dbt compile / dbt test / SQLFluff
```

Tasks:

- Add GitHub Actions workflow
- Add SQLFluff
- Run dbt compile automatically
- Run dbt test automatically
- Validate SQL format before merging

---

## 18. Future Improvements

In the next stages, this project will be improved by:

- Adding raw JSON or Parquet storage
- Adding MinIO as an S3-compatible raw storage layer
- Adding PySpark for scalable data processing
- Exploring Databricks Free Edition for Spark and Delta Lake workflows
- Adding Delta Lake as the lakehouse storage layer
- Expanding Snowflake or PostgreSQL as the analytics warehouse
- Adding dbt transformations on top of warehouse tables
- Adding Soda Core for data quality checks
- Adding SQLFluff for SQL linting
- Adding GitHub Actions for CI/CD
- Building a BI dashboard using Metabase or Power BI
- Improving Airflow orchestration for the full pipeline
- Adding documentation for data models and metrics

---

## 19. Project Purpose

This project is built as a portfolio project for practicing Data Engineering and Analytics Engineering skills.

Through this project, I practice:

- Real-time data ingestion
- Streaming data pipeline design
- Kafka event streaming
- Cloud data warehouse loading
- Object storage with MinIO
- PySpark data processing
- Lakehouse concepts with Delta Lake
- Data warehouse modeling
- SQL transformation with dbt
- Data quality testing
- Workflow orchestration with Airflow
- BI dashboard preparation
- Docker-based development
- CI/CD with GitHub Actions
- SQL linting with SQLFluff
- Git and GitHub project management

---

## 20. Author

**Lâm Phước Dị**

Major: Data Science  
Career Direction: Data Analyst / Analytics Engineer / Data Engineer
