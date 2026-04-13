# Crypto ETL Pipeline

A production-style cryptocurrency price pipeline that extracts live data from the CryptoCompare API, validates data quality, loads it into PostgreSQL, and runs dbt transformations — all orchestrated automatically via Apache Airflow.

---

## Architecture

```
CryptoCompare API
      ↓
Apache Airflow (hourly)
      ↓
extract → transform → validate (Great Expectations) → load → dbt run
      ↓
PostgreSQL (raw)
      ↓
dbt models (staging → marts)
```

---

## Tech Stack

| Layer | Tool |
|---|---|
| Language | Python 3.12 |
| Orchestration | Apache Airflow 3.x |
| Database | PostgreSQL 18 |
| Data Quality | Great Expectations 1.15.1 |
| Transformations | dbt (dbt-postgres) |
| Environment | python-dotenv |
| Timezone | IST (Asia/Kolkata) |

---

## Pipeline

**Coins tracked:** BTC, ETH, SOL, DOGE, ADA, XRP

**Airflow DAG (`crypto_etl_pipeline`) — runs hourly:**

1. `extract_crypto_prices` — fetches live prices from CryptoCompare API
2. `transform` — flattens nested JSON, adds IST timestamp
3. `validate_data` — runs 10 Great Expectations checks across 4 columns
4. `load` — upserts into PostgreSQL (`ON CONFLICT DO UPDATE`)
5. `run_dbt` — triggers dbt to rebuild transformation models

---

## Database

**Table:** `crypto_prices`

```sql
CREATE TABLE crypto_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10),
    price_usd NUMERIC(20, 8),
    fetched_at TIMESTAMP,
    volume_24h_usd NUMERIC(20, 8)
);

ALTER TABLE crypto_prices 
ADD CONSTRAINT unique_symbol_fetched_at 
UNIQUE (symbol, fetched_at);
```

---

## dbt Models

```
raw: crypto_prices
      ↓
stg_crypto_prices       (view)  — clean select on raw table
      ↓
mart_latest_prices      (table) — latest price per coin
mart_daily_avg          (table) — daily average price and volume per coin
```

**dbt tests:** `not_null`, `unique`, `accepted_values`, `unique_combination_of_columns` across all mart models.

---

## Data Quality (Great Expectations)

10 expectations across 4 columns:

| Column | Checks |
|---|---|
| `symbol` | not null, in set [BTC, ETH, SOL, DOGE, ADA, XRP] |
| `price_usd` | not null, > 0, type float |
| `fetched_at` | not null, type Timestamp |
| `volume_24h_usd` | not null, > 0, type float |

Pipeline stops at the validation step if any check fails.

---

## Project Structure

```
~/crypto-airflow/
├── dags/
│   └── crypto_etl.py        ← Airflow DAG
├── crypto_dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_crypto_prices.sql
│   │   └── marts/
│   │       ├── mart_latest_prices.sql
│   │       ├── mart_daily_avg.sql
│   │       └── marts.yml
│   ├── packages.yml
│   └── dbt_project.yml
├── .env
└── airflow.cfg
```

---

## Setup

### Prerequisites
- WSL2 (Ubuntu)
- PostgreSQL 18 (Windows)
- Python 3.12

### 1. Clone and install dependencies

```bash
git clone <your-repo-url>
cd crypto-airflow
python3 -m venv airflow-env
source airflow-env/bin/activate
pip install apache-airflow psycopg2-binary requests python-dotenv great-expectations pandas pytz dbt-postgres
```

### 2. Configure environment

Create `.env` in `~/crypto-airflow/`:

```
API_KEY=your_cryptocompare_api_key
DB_HOST=172.30.48.1
DB_NAME=cryptodb
DB_USER=postgres
DB_PASSWORD=your_password
```

### 3. Set up PostgreSQL (Windows)

- Set `listen_addresses = '*'` in `postgresql.conf`
- Add `172.30.48.0/24 md5` to `pg_hba.conf`
- Add Windows Firewall inbound rule for TCP port 5432
- Create `cryptodb` database and `crypto_prices` table (SQL above)

### 4. Configure dbt

```bash
cd crypto_dbt
dbt deps
dbt debug   # verify connection
```

### 5. Run Airflow

```bash
cd ~/crypto-airflow
source airflow-env/bin/activate
export AIRFLOW_HOME=~/crypto-airflow
airflow standalone
```

Open `http://localhost:8080` — credentials in `simple_auth_manager_passwords.json.generated`.

Enable and trigger the `crypto_etl_pipeline` DAG.
