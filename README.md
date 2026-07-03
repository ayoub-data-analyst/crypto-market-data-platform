# Crypto Big Data Pipeline

An end-to-end data pipeline that ingests live cryptocurrency market data, processes it through a medallion (Bronze/Silver/Gold) architecture, loads it into Snowflake, and visualizes it in Tableau — all orchestrated with Apache Airflow.

## Architecture

```
CoinGecko API
      │
      ▼
 ┌─────────┐      ┌─────────┐      ┌─────────┐      ┌────────────┐      ┌──────────┐
 │  Bronze │ ───▶ │  Silver │ ───▶ │  Gold   │ ───▶ │  Snowflake │ ───▶ │ Tableau  │
 │ (raw)   │      │(cleaned)│      │(modeled)│      │  (DW)      │      │ Dashboard│
 └─────────┘      └─────────┘      └─────────┘      └────────────┘      └──────────┘
      │                 │                │
      └─────────────────┴────────────────┘
                 MinIO (S3-compatible object storage)

        Orchestrated end-to-end by Apache Airflow
```

- **Ingestion (Bronze):** `bronze/ingestion/coingecko_client.py` calls the CoinGecko `/coins/markets` endpoint (top 100 coins by market cap, priced in USD, no sparkline data). `bronze/ingestion/ingest.py` wraps that response as UTF‑8 JSON bytes and writes it straight into MinIO — no local file is written to disk.
- **Storage layout:** Every run lands in a date-partitioned object path so each day's snapshot is kept immutable and addressable:
  ```
  <BRONZE_BUCKET>/YYYY/MM/DD/raw.json
  ```
- **Processing (Silver):** `silver/read_bronze.py` reconstructs today's partition path and pulls the matching object back out of MinIO into a pandas `DataFrame`. `silver/transform.py` cleans/types it, and `silver/save_silver.py` persists the result as the Silver dataset.
- **Processing (Gold):** `gold/read_silver.py` reads the Silver dataset, then `gold/build_dim_crypto.py`, `gold/build_dim_date.py`, and `gold/build_fact_crypto_market.py` reshape it into dimension/fact tables. `gold/build_gold.py` orchestrates these steps and `gold/save_gold.py` persists the resulting Gold-layer tables.
- **Warehouse (Snowflake):** `snowflake/create_schema.py` provisions the schema/tables, and `snowflake/load_data.py` (via `snowflake/connection.py`) loads the Gold tables into Snowflake as a star schema, queried directly by Tableau:
  - `FACT_CRYPTO_MARKET` — `CRYPTO_KEY`, `DATE_KEY`, `CURRENT_PRICE`, `MARKET_CAP`, `MARKET_CAP_RANK`, `TOTAL_VOLUME`, `HIGH_24H`, `LOW_24H`, `PRICE_CHANGE_24H`, `PRICE_CHANGE_PERCENTAGE_24H`
  - `DIM_CRYPTO` — `CRYPTO_KEY`, `ID`, `NAME`, `SYMBOL`
  - `DIM_DATE` — `DATE_KEY`, `DATE`, `DAY`, `WEEK`, `MONTH`, `YEAR`
- **Orchestration:** `airflow/dags/crypto_pipeline_dag.py` defines the `crypto_pipeline` DAG, which runs the Bronze → Silver → Gold → Snowflake steps as tasks (e.g. the `bronze_ingestion` task) on a schedule (and supports manual/backfill runs).
- **Visualization:** `tableau/Crypto.twb` connects live to the Snowflake warehouse via a federated data source and powers a set of KPI and market-analysis views (see [Tableau Dashboard](#tableau-dashboard) below).

## Tech Stack

| Layer | Technology |
|---|---|
| Data source | [CoinGecko API](https://www.coingecko.com/en/api) |
| Object storage | MinIO (S3-compatible) |
| Processing | Python, pandas, PyArrow |
| Cloud storage SDKs | boto3, s3fs, minio (Python client) |
| Orchestration | Apache Airflow |
| Data warehouse | Snowflake |
| Visualization | Tableau |
| Containerization | Docker / Docker Compose |

## Pipeline Walkthrough

### 1. Fetch data from CoinGecko

```python
# bronze/ingestion/coingecko_client.py
import requests

def fetch_crypto_data():
    url = "https://api.coingecko.com/api/v3/coins/markets"
    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 100,
        "page": 1,
        "sparkline": False
    }
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()
```

### 2. Write the raw response to the Bronze bucket in MinIO

The loader script builds today's partition path, serializes the payload to JSON bytes, and uploads it directly (in-memory, via `BytesIO`) with the `minio` client:

```python
path = f"{today.year}/{today.month:02d}/{today.day:02d}/raw.json"

client.put_object(
    bucket_name=BRONZE_BUCKET,
    object_name=path,
    data=BytesIO(json_bytes),
    length=len(json_bytes),
    content_type="application/json"
)
```

### 3. Read Bronze data back out for Silver processing

```python
# silver layer
def read_bronze():
    today = datetime.now()
    path = f"{today.year}/{today.month:02d}/{today.day:02d}/raw.json"

    response = client.get_object(BRONZE_BUCKET, path)
    json_data = json.loads(response.read().decode("utf-8"))

    return pd.DataFrame(json_data)
```

From here, the Silver step cleans/types the columns coming back from CoinGecko (price, market cap, 24h high/low, 24h change, etc.), and the Gold step reshapes that into the fact/dimension tables that get loaded into Snowflake.

### 4. Local infrastructure

`docker-compose.yml` spins up MinIO as the S3-compatible object store backing the Bronze layer:

```yaml
version: '3.8'

services:
  minio:
    image: minio/minio
    container_name: minio
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: admin
      MINIO_ROOT_PASSWORD: admin123
    command: server /data --console-address ":9001"
    volumes:
      - minio_data:/data

volumes:
  minio_data:
```

## Tableau Dashboard

`tableau/Crypto.twb` connects to Snowflake through a federated data source joining `FACT_CRYPTO_MARKET`, `DIM_CRYPTO`, and `DIM_DATE`, and includes the following worksheets:

| Worksheet | Purpose |
|---|---|
| KPI - Current Price | Headline current price indicator |
| KPI - Market Cap | Headline market cap indicator |
| KPI - Price Change % | Headline 24h price change (%) indicator |
| KPI - Total Volume | Headline 24h trading volume indicator |
| Market Analysis | Trend/comparison view across coins over time |
| Top Market Cap | Ranking of coins by market capitalization |
| Top Volume | Ranking of coins by trading volume |
| Treemap | Proportional view of coins by size (e.g. market cap) |

The workbook also defines a parameter-driven color gradient (`ColorEnd` / `ParameterColorEnd1`) used to style the KPI and treemap visuals.

## Project Structure

```
crypto-bigdata-pipeline/
├── airflow/
│   ├── config/
│   ├── dags/
│   │   └── crypto_pipeline_dag.py       # Airflow DAG (id: crypto_pipeline) orchestrating the pipeline
│   ├── logs/                            # Per-run task logs (e.g. task_id=bronze_ingestion)
│   └── plugins/
├── bronze/
│   └── ingestion/
│       ├── coingecko_client.py          # Calls the CoinGecko API
│       └── ingest.py                    # Writes the raw response into MinIO (Bronze)
├── silver/
│   ├── read_bronze.py                   # Reads raw JSON back out of MinIO
│   ├── transform.py                     # Cleans/types the raw data
│   └── save_silver.py                   # Persists the cleaned Silver dataset
├── gold/
│   ├── read_silver.py                   # Reads the Silver dataset
│   ├── build_dim_crypto.py              # Builds the DIM_CRYPTO dimension
│   ├── build_dim_date.py                # Builds the DIM_DATE dimension
│   ├── build_fact_crypto_market.py      # Builds the FACT_CRYPTO_MARKET fact table
│   ├── build_gold.py                    # Orchestrates the Gold build step
│   └── save_gold.py                     # Persists the Gold-layer tables
├── snowflake/
│   ├── connection.py                    # Snowflake connection helper
│   ├── create_schema.py                 # Creates the warehouse schema/tables
│   └── load_data.py                     # Loads Gold data into Snowflake
├── utils/
│   ├── minio_client.py                  # MinIO/S3 client setup
│   ├── config.py                        # Bucket names and shared config
│   └── logs/
├── notebooks/
│   └── test.ipynb                       # Scratch/exploration notebook
├── tableau/
│   └── Crypto.twb                       # Tableau workbook / dashboard
├── sql/
├── docker/
├── docker-compose.yml                   # MinIO (and other) service definitions
├── Dockerfile
├── requirements.txt                     # Python dependencies
└── README.md
```

> `__pycache__` directories and the top-level `logs/` folder (Airflow scheduler/DAG-processor logs) are build/runtime artifacts and aren't part of the source layout above.

## Prerequisites

- Python 3.10+
- Docker and Docker Compose
- A Snowflake account (for the warehouse layer)
- Tableau Desktop or Tableau Server/Cloud (to open the dashboard)

## Setup

1. **Clone the repository and install dependencies**

   ```bash
   git clone <repo-url>
   cd crypto-bigdata-pipeline
   pip install -r requirements.txt
   ```

2. **Start local infrastructure (MinIO)**

   ```bash
   docker-compose up -d
   ```

   MinIO will be available at:
   - API: `http://localhost:9000`
   - Console: `http://localhost:9001` (default credentials: `admin` / `admin123` — change these before any non-local use)

3. **Configure environment variables**

   Create a `.env` file with your MinIO/S3 and Snowflake credentials, e.g.:

   ```env
   MINIO_ENDPOINT=localhost:9000
   MINIO_ACCESS_KEY=admin
   MINIO_SECRET_KEY=admin123
   BRONZE_BUCKET=bronze

   SNOWFLAKE_ACCOUNT=xxxx
   SNOWFLAKE_USER=xxxx
   SNOWFLAKE_PASSWORD=xxxx
   SNOWFLAKE_WAREHOUSE=COMPUTE_WH
   SNOWFLAKE_DATABASE=CRYPTO_DB
   SNOWFLAKE_SCHEMA=CRYPTO_SCHEMA
   ```

4. **Run the pipeline**

   Manually, layer by layer:

   ```bash
   python bronze/ingestion/ingest.py          # Bronze: fetch + land raw JSON in MinIO
   python silver/save_silver.py               # Silver: clean/transform
   python gold/build_gold.py                  # Gold: build dim/fact tables
   python snowflake/create_schema.py          # (first run only) create warehouse schema
   python snowflake/load_data.py              # Load Gold tables into Snowflake
   ```

   Or, via Airflow — point `AIRFLOW_HOME` at the `airflow/` directory, start the scheduler/webserver, and trigger the `crypto_pipeline` DAG (`airflow/dags/crypto_pipeline_dag.py`) from the CLI or UI:

   ```bash
   airflow dags trigger crypto_pipeline
   ```

5. **Open the dashboard**

   Open `tableau/Crypto.twb` in Tableau Desktop and point the Snowflake connection to your own account/warehouse credentials.

## Notebooks

`notebooks/test.ipynb` is a scratch notebook for ad hoc exploration/debugging of the pipeline data — not part of the production flow.

## Data Model (Snowflake)

| Table | Description |
|---|---|
| `FACT_CRYPTO_MARKET` | Daily fact table with `CURRENT_PRICE`, `MARKET_CAP`, `MARKET_CAP_RANK`, `TOTAL_VOLUME`, keyed by `CRYPTO_KEY` and `DATE_KEY` |
| `DIM_CRYPTO` | Coin dimension with `ID`, `NAME`, `SYMBOL` |
| `DIM_DATE` | Date dimension with `DATE`, `DAY`, `WEEK`, `MONTH`, `YEAR` |

## Notes

- Credentials in `docker-compose.yml` / `.env` are for local development only — rotate them before deploying anywhere shared.
- The `.gitignore` excludes `.venv/`, `.env`, and Python bytecode artifacts.

## License

Add your license of choice here.