# Scheduled Retail Data Pipeline

## 1. Project Overview

An automated batch data pipeline that extracts synthetic
retail data from PostgreSQL, processes it using Apache
Spark and stores aggregated results in Parquet format.

Apache Airflow orchestrates the complete workflow.

## 2. Technology Stack

| Technology | Version / Configuration |
|---|---|
| Operating System | Ubuntu Linux |
| Python | 3.14.4 |
| Airflow Python | 3.12 |
| Apache Airflow | 3.1.3 |
| Apache Spark / PySpark | 4.0.1 |
| Java | OpenJDK 17 |
| PostgreSQL | 16.16 |
| Docker | Docker Desktop |
| Airflow Executor | LocalExecutor |
| Spark Master | local[2] |
| PyArrow | 26.0.1 |
| Raw and Output Format | Snappy-compressed Parquet |

## 3. Architecture

```mermaid
flowchart TD
    A[Airflow Scheduler] --> B[Calculate Batch Date]
    B --> C[Import Customers]
    B --> D[Import Products]
    B --> E[Import Orders]
    DB[(PostgreSQL)] --> C
    DB --> D
    DB --> E
    C --> F[Raw Parquet Files]
    D --> F
    E --> F
    F --> G[BashOperator]
    G --> H[Shell Script]
    H --> I[spark-submit]
    I --> J[PySpark Transformation]
    J --> K[Parquet Output]
```

## 4. Database Design

The PostgreSQL database contains three related tables.

| Table | Records | Primary Key |
|---|---:|---|
| customers | 2000 | customer_id |
| products | 1000 | product_id |
| orders | 10000 | order_id |
| Total | 13000 | |

The orders table references customers and products
through foreign keys.

Synthetic data is generated using Faker.

## 5. Project Structure

```text
scheduled-data-pipeline/
├── dags/
│   └── retail_pipeline.py
├── scripts/
│   ├── generate_data.py
│   ├── import_data.py
│   └── run_transform.sh
├── jobs/
│   └── transform.py
├── sql/
│   └── schema.sql
├── screenshots/
├── .env.example
├── .gitignore
├── requirements.txt
├── requirements-airflow.txt
└── README.md
```

## 6. Prerequisites

- Linux operating system
- Python 3.14 and Python 3.12
- Java 17
- Docker
- Git

## 7. Environment Setup

Install the required system packages.

```bash
sudo apt update
sudo apt install python3-venv openjdk-17-jdk -y
```

Configure Java.

```bash
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(which java)")")")"
export PATH="$JAVA_HOME/bin:$PATH"
```

Create the pipeline virtual environment.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Create a separate Airflow virtual environment.

```bash
.venv/bin/uv python install 3.12
.venv/bin/uv venv --python 3.12 --seed .airflow-venv
.airflow-venv/bin/python -m pip install -r requirements-airflow.txt
```

## 8. PostgreSQL Setup

For Docker Desktop on Linux:

```bash
systemctl --user start docker-desktop
docker context use desktop-linux
```

Create the environment configuration.

```bash
cp .env.example .env
chmod 600 .env
```

Replace the placeholder password in .env before
starting PostgreSQL.

For a fresh database installation:

```bash
docker volume create postgres_data

docker run -d \
  --name pipeline-postgres \
  --env-file .env \
  -p 127.0.0.1:5433:5432 \
  -v postgres_data:/var/lib/postgresql/data \
  postgres:16
```

Verify database readiness.

```bash
docker exec pipeline-postgres \
pg_isready -U pipeline_user -d retail_db
```

Import the schema into the empty database.

```bash
docker exec -i pipeline-postgres \
psql -v ON_ERROR_STOP=1 \
-U pipeline_user -d retail_db < sql/schema.sql
```

Generate synthetic data.

```bash
.venv/bin/python scripts/generate_data.py
```

Note: The generation script replaces existing synthetic
records. Run it only when initializing or intentionally
resetting the dataset.

## 9. Manual Pipeline Execution

Calculate the batch date in IST.

```bash
BATCH_DATE=$(TZ=Asia/Kolkata date +%F)
```

Extract the three PostgreSQL tables.

```bash
.venv/bin/python scripts/import_data.py \
--batch-date "$BATCH_DATE" --table all
```

Run the Spark transformation.

```bash
chmod +x scripts/run_transform.sh
bash scripts/run_transform.sh "$BATCH_DATE"
```

Raw Parquet files are stored under:

```text
data/raw/batch_date=YYYY-MM-DD/
```

Processed Parquet files are stored under:

```text
data/processed/batch_date=YYYY-MM-DD/
```

## 10. Airflow Configuration

Activate the Airflow environment.

```bash
source .airflow-venv/bin/activate

export AIRFLOW_HOME="$PWD/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DEFAULT_TIMEZONE=Asia/Kolkata
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=4
export AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG=1

airflow standalone
```

Open the Airflow interface at:

http://localhost:8080

In another terminal, activate the Airflow environment
and set the same Airflow configuration variables.

Create the import pool.

```bash
airflow pools set import_pool 2 \
"Maximum two concurrent imports"
```

Enable and trigger the DAG.

```bash
airflow dags unpause retail_data_pipeline
airflow dags trigger retail_data_pipeline
```

## 11. Scheduling and Reliability

- Schedule: Daily at 09:00 AM IST.
- Cron expression: 0 9 * * *
- Retries: 2 additional attempts.
- Retry delay: 1 minute.
- Task execution timeout: 10 minutes.
- Maximum active DAG runs: 1.
- Maximum concurrent import tasks: 2.
- Catchup: Disabled.
- Batch date calculated once per DAG run.

## 12. Transformation Logic

PostgreSQL records are extracted using psycopg2 and
converted into Snappy-compressed Parquet using PyArrow.
PySpark reads the raw Parquet files using their stored schema.

The transformation:

1. Joins orders with customers using customer_id.
2. Joins orders with products using product_id.
3. Calculates revenue as quantity multiplied by unit_price.
4. Groups records by city and product category.
5. Calculates total orders, quantity and revenue.
6. Writes the result in Parquet format.

The transformation does not connect directly to PostgreSQL.
It reads the previously extracted local Parquet files.

## 13. Process Tracing

Trigger the DAG with an optional hold argument.

```bash
airflow dags trigger retail_data_pipeline \
--conf '{"hold":180}'
```

During the hold period, inspect the Linux process tree.

```bash
pstree -ap
```

Observed process hierarchy:

```text
bash (269111)
  └── airflow (270314)
      └── airflow (270328)
          └── airflow worker (270382)
              └── airflow worker (274187)
                  └── bash (274188)
                      └── java (274194)
                          └── python (274257)
```

PySpark communicates with the Spark JVM using Py4J
over a local socket connection.

Spark local[2] allows two concurrent local task
execution threads.

The hold argument keeps the application alive before
SparkSession cleanup.

PIDs change between executions. Exact internal roles
of the Airflow parent processes were not independently
verified.

## 14. Testing and Validation

| Test | Result |
|---|---|
| Scheduled DAG execution | PASS |
| Automatic retry and recovery | PASS |
| Same-date logical idempotency | PASS |
| Spark failure and session cleanup | PASS |
| Import pool configuration | VERIFIED |

### Verified Transformation Results

| Metric | Value |
|---|---:|
| Aggregated rows | 48 |
| Total orders | 10000 |
| Total quantity | 55038 |
| Total revenue | 1388735334.97 |

### Parquet Migration Validation

Validated on 9 December 2026:

- Raw Parquet extraction: PASS.
- Manual PySpark transformation: PASS.
- Manual Airflow DAG execution: PASS (13.344 seconds).
- Final aggregate verification: PASS.
- Raw Parquet SHA256 comparison: PASS.
- Processed logical record comparison: PASS.

Evidence: screenshots/parquet_idempotency_test.txt

The earlier scheduled execution, retry and failure tests
were performed before the Parquet migration.

### Failure Handling

A transformation was executed using a batch date
for which no input files existed.

Observed result:

- SparkSession started.
- Missing input path detected.
- Transformation failed.
- SparkSession stopped.
- Shell returned exit code 1.

This verifies error propagation and SparkSession cleanup
for the tested failure scenario.

## 15. Evidence

Test outputs and process tracing evidence are available
in the screenshots directory.

## 16. Security and Limitations

- Database credentials are stored in a local .env file.
- Credentials, generated data and runtime files are
  excluded from version control.
- This project uses local execution, not a distributed
  production Spark cluster.
- Idempotency was verified against unchanged source data.
- Logical output equality does not imply byte-identical
  Parquet files.
- Separate table imports do not guarantee a shared
  transactional snapshot during concurrent source updates.
- Extraction uses fetchall and inferred Arrow schemas.
  Large datasets and empty tables require additional handling.
- Scheduled runs require the Airflow services to be active.
- Airflow standalone is intended for development and testing.

## 17. Conclusion

The project demonstrates a complete scheduled batch
data engineering workflow using PostgreSQL, Python,
Bash, Apache Airflow and Apache Spark.

It implements data extraction, transformation,
date-based output storage, retry handling, concurrency
control, process tracing and failure cleanup.
