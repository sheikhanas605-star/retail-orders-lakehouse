# Retail Orders Lakehouse

[![CI](https://github.com/sheikhanas605-star/retail-orders-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/sheikhanas605-star/retail-orders-lakehouse/actions/workflows/ci.yml)

A daily batch pipeline for a made-up online fashion store, built end to end: a Postgres source,
an S3 data lake in three layers, PySpark on AWS Glue, a dbt star schema with SCD Type 2 history,
Airflow orchestration with a data-quality gate and alerts, Terraform for the cloud, and CI that
runs the whole pipeline on every push without AWS keys.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source"]
        GEN["generator<br/>one shop day"] --> PG[("Postgres<br/>5 tables")]
    end
    subgraph LAKE["Data lake: local folder or S3"]
        BR["bronze/<br/>raw Parquet,<br/>dt= per day"]
        SI["silver/<br/>typed, deduplicated"]
        QU["quarantine/<br/>bad rows + reason"]
    end
    subgraph WH["Warehouse: dbt on DuckDB"]
        STG["staging views"] --> SNAP["SCD2 snapshot"]
        STG --> DIM["dimensions"]
        SNAP --> DIM
        STG --> FCT["facts"]
        DIM --> FCT
        FCT --> MART["marts"]
    end
    PG -- "extract<br/>watermarks" --> BR
    BR -- "PySpark / Glue" --> SI
    BR -- "PySpark / Glue" --> QU
    SI --> STG
    AF{{"Airflow: retail_daily<br/>one run per day"}} -.-> GEN
    AF -.-> BR
    AF -.-> SI
    AF -.-> STG
```

| Layer | What it holds | Built by |
|---|---|---|
| Source | `customers`, `products`, `orders`, `order_items`, `payments` in Postgres 16 | `generator/` |
| Bronze | Each day's changed rows exactly as pulled: `bronze/<table>/dt=YYYY-MM-DD/part-000.parquet` | `extract/` |
| Silver | Typed, trimmed, one row per key per day; bad rows moved to `quarantine/` with a reason | `spark/` (local Spark or AWS Glue) |
| Gold | Star schema (`dim_customer` SCD2, `dim_product`, `dim_date`, `fct_order_items`, `fct_payments`) and 3 marts | `dbt/` |

### The daily DAG

```mermaid
flowchart LR
    G[generate] --> E
    subgraph E[extract TaskGroup]
        direction TB
        c[customers]
        p[products]
        o[orders]
        i[order_items]
        y[payments]
    end
    E --> S[bronze_to_silver] --> Q{{check_quality}}
    Q -- "pass" --> D[dbt_build]
    Q -- "over 5% quarantined" --> X["fail: dbt skipped,<br/>alert written"]
    D --> C1[check_counts]
    D --> C2[check_revenue]
```

### dbt lineage

```mermaid
flowchart LR
    s1[(silver.customers)] --> stg_customers --> customers_snapshot --> dim_customer
    s2[(silver.products)] --> stg_products --> dim_product
    s3[(silver.orders)] --> stg_orders
    s4[(silver.order_items)] --> stg_order_items
    s5[(silver.payments)] --> stg_payments
    stg_order_items --> fct_order_items
    stg_orders --> fct_order_items
    dim_customer --> fct_order_items
    stg_payments --> fct_payments
    stg_orders --> fct_payments
    fct_order_items --> mart_daily_sales
    stg_orders --> mart_daily_sales
    fct_order_items --> mart_customer_ltv
    stg_orders --> mart_delivery_sla
    dim_date
```

## Quickstart (3 commands)

Needs Docker and `make`. Everything runs locally; no AWS account needed.

```bash
cp .env.example .env     # set AIRFLOW_UID to the output of `id -u`
make airflow-up          # Postgres + Airflow 3.4 (first build takes a few minutes) -> http://localhost:8080, airflow / airflow
make backfill            # runs 15 Nov - 14 Dec 2026 one day at a time (about 26 minutes)
```

Then open the Airflow UI, click `retail_daily`, and watch the grid turn green.

To run the steps by hand instead (and for tests): `make venv && source .venv/bin/activate`, then
`make up history extract check silver dbt revenue DATE=2026-12-14 test`.

### The failure demo

```bash
make demo-break DATE=2026-12-14 && make rerun DATE=2026-12-14   # source sends 300 broken order lines
cat alerts/alerts.log                                           # check_quality failed, dbt was skipped
make demo-fix DATE=2026-12-14 && make rerun DATE=2026-12-14     # source fixed, rerun: green again
```

## Data quality: what is checked, and where

| Check | Where | On failure |
|---|---|---|
| Every Postgres row reached bronze (distinct keys = source rows) | `scripts/check_counts.py`, Airflow + CI | task fails |
| Silver + quarantine = bronze, per table | inside the Spark job | job fails |
| Bad rows quarantined with a reason: `missing_key`, `bad_qty`, `duplicate_payment_event`, `older_version` | `spark/bronze_to_silver.py` | rows kept aside, not dropped |
| Quarantine share per table per day at most 5% (normal days peak at 2.2%) | `scripts/check_quality.py`, before dbt | run stops, alert |
| unique, not_null, accepted_values, relationships | dbt `schema.yml` | dbt build fails |
| line amount = qty x unit price; no bad qty in facts; one current version per customer | dbt singular tests | dbt build fails |
| Missing customer email | dbt test with `severity: warn` | warning only (real-world mess, not a bug) |
| Source freshness: warn after 1 day, error after 3 | `make freshness` | warn / error |
| One day's revenue: Postgres = dbt mart, to the paisa | `scripts/check_revenue.py`, Airflow + CI | task fails |

## Design decisions

| Decision | Why | Trade-off |
|---|---|---|
| **Incremental extract with watermarks** (`etl_watermarks`) | Pull only changed rows; a rerun reuses its recorded window, so it is idempotent | Query-based capture sees only the latest state of a row, not every change, and misses hard deletes |
| **Watermark saved after the file is written** | A crash part-way simply reruns; nothing is skipped | none |
| **Older dates keep their bronze file on rerun** | Once later dates exist, the source has moved on: re-pulling an old window returns fewer rows. Bronze is the replay point | Fixing an old day means fixing bronze, not re-extracting |
| **Parquet, partitioned by `dt=`** | Columnar, typed, compressed; readers skip whole days they do not need | Many small files if partitions are too fine |
| **Medallion layers (bronze, silver, gold)** | Raw data is never changed, so any later step can be rebuilt from it | More storage |
| **Quarantine instead of delete** | Bad rows stay visible with a reason; silver + quarantine = bronze proves nothing was lost | One more folder to watch |
| **PySpark, runnable locally and on Glue** | Same file, same results: Glue run for 14 Dec matched local exactly | Glue 5.0 is Spark 3.5, so 4.x-only APIs are avoided |
| **Dynamic partition overwrite + `repartition("dt")`** | A run replaces only its own days, one file per day | See limitations |
| **dbt on DuckDB** | Free, a single file, reads Parquet on S3 directly; models are plain SQL that would move to Snowflake / BigQuery / Redshift by changing the profile | Single writer, one machine |
| **Star schema, grain = one order line** | Simple joins and fast sums for analysts | Order status lives in staging, because it changes after the sale |
| **SCD Type 2 via a dbt snapshot** | An order links to the customer version true at that time (`customer_key`) | More rows; needs day-by-day runs to see history |
| **Incremental fact, delete+insert, 1-day lookback** | Reprocesses only recent days; late files are caught; reruns never duplicate | Very late data (over a day) needs a full refresh |
| **Airflow LocalExecutor** | One machine; no Redis or Celery workers to run | No horizontal scaling |
| **Project packages in their own venv in the Airflow image** | Airflow pins hundreds of versions; pyspark and dbt cannot break it, or be broken by it | A bigger image |
| **`depends_on_past` + `max_active_runs=1`** | Watermarks and the snapshot need days in order | A failed day blocks later days until fixed (on purpose) |
| **Airflow uses a local lake and dbt target `local`** | Hundreds of task runs cost nothing; Airflow containers hold no AWS keys | The S3 copy is updated separately |
| **Terraform for S3, IAM and Glue** | Reviewable, repeatable infrastructure; least-privilege pipeline user | State holds a secret, so it is git-ignored |
| **CI runs the real pipeline on 3 days** | Catches broken SQL, Spark or wiring, not just unit bugs; no AWS keys needed | About a minute of install time per run |

## Measured numbers

All measured on a Windows 11 laptop (WSL2, 16 GB RAM) and AWS ap-southeast-2, 18-19 Dec 2026.

| What | Result |
|---|---|
| Source data, 30 days | customers 2,456 · products 300 · orders 15,075 · order_items 26,301 · payments 15,198 |
| Bronze, built day by day | 3,106 customer rows, 416 product rows, 37,751 order rows (every change kept) |
| Silver vs quarantine | order_items 26,236 + 65 `bad_qty`; payments 15,055 + 143 duplicate events |
| Spark, 30 days, local | about 35 s |
| AWS Glue, 1 day (5.0, 2 x G.1X) | 86 s, 172 DPU-seconds (about $0.02); counts identical to local |
| Glue crawler | 45 s, 5 tables in the Data Catalog, partitioned by `dt` |
| Airflow 30-day backfill | 30 / 30 green in 26 min; 51 s per day on average (40-139 s) |
| Full 30-day rerun | 24 lake and warehouse tables identical (row counts and content hash) |
| SCD Type 2 | 3,106 versions for 2,456 customers; 650 later versions, up to 5 for one customer |
| dbt build | 51 nodes: 50 pass, 1 warning (25 customers without email) |
| Revenue check | Postgres = dbt on 15 Nov, 1 Dec and 14 Dec (e.g. 2,104,874.31 on 14 Dec) |
| Failure demo | 302 of 891 order lines quarantined (33.9%) → gate fails, dbt skipped, alert written |
| Tests and CI | 19 pytest unit tests; GitHub Actions runs lint, tests and the 3-day pipeline in about 2 minutes (46 s of it is installing packages) |

## What changes at 100x

At 50,000 orders a day and many more tables, this design changes in these places:

- **Capture:** log-based CDC (Debezium or AWS DMS reading the Postgres WAL) instead of `updated_at` queries, so every change and every delete is captured.
- **Lake tables:** Apache Iceberg or Delta instead of plain Parquet folders: ACID commits, `MERGE`, schema evolution, time travel, and compaction of small files.
- **Compute:** Glue (or EMR) for every Spark run with auto-scaling workers; Airflow triggers it with the Glue operator instead of running Spark in the task.
- **Warehouse:** dbt on Snowflake, BigQuery, Redshift or Athena instead of a single DuckDB file; the models stay the same.
- **Orchestration:** managed Airflow (MWAA) with the Celery or Kubernetes executor; one DAG per domain; datasets to trigger downstream DAGs.
- **Quality:** thresholds learned from history (z-score on daily counts) instead of a fixed 5%; contracts on source schemas.
- **Operations:** Terraform remote state in S3 with locking, separate dev and prod accounts, CI that deploys; bronze moved to Glacier after 30 days instead of expiring.

## Known limitations

- Query-based extraction keeps only the latest state of a row per run and cannot see hard deletes.
- If a rerun produces zero rows for a day, Spark's dynamic overwrite leaves that day's previous silver or quarantine folder in place.
- DuckDB allows one writer at a time; Airflow runs days strictly one by one.
- The S3 lake holds the Day 1-3 load (all 30 days generated, then extracted); the day-by-day Airflow lake with full history is local. The S3 bucket expires bronze after 30 days (`bronze_retention_days`).

## Run against S3 and Glue

```bash
cd terraform && terraform init && terraform apply   # bucket, IAM user and policy, Glue role, job, crawler
terraform output lake_uri                           # -> LAKE_URI in .env
terraform output pipeline_access_key_id             # -> AWS_ACCESS_KEY_ID
terraform output -raw pipeline_secret_access_key    # -> AWS_SECRET_ACCESS_KEY
make extract && make check                          # bronze on S3
aws glue start-job-run --job-name retail-bronze-to-silver --arguments '{"--date":"2026-12-14"}'
aws glue start-crawler --name retail-silver
make dbt                                            # dbt target s3 reads silver from the bucket
```

The bucket is private and encrypted; the pipeline user's policy reaches only that bucket.

## Repo layout

```
sql/schema.sql                 source tables, generated_days, etl_watermarks
generator/                     seeded, idempotent shop-day generator (rows.py is pure and unit tested)
extract/windows.py             watermark window logic (unit tested)
extract/extract.py             Postgres -> bronze Parquet, local or S3
spark/bronze_to_silver.py      PySpark cleaning, quarantine, dynamic partition overwrite; also the Glue script
dbt/                           sources, staging, snapshot, dims, facts, marts, tests; targets s3 and local
airflow/Dockerfile             Airflow 3.4.1 + Java 21 + project venv
airflow/dags/retail_daily.py   the daily DAG
scripts/                       check_counts, check_quality, check_revenue, demo_bad_rows
terraform/                     S3, IAM, Glue job, crawler, catalog database
.github/workflows/ci.yml       lint, tests and the pipeline on 3 days
tests/                         pytest
```

## Make targets

| Target | Does |
|---|---|
| `make airflow-up` / `airflow-down` | start / stop Postgres and Airflow |
| `make backfill START= END=` | run the DAG for a date range, one day at a time |
| `make rerun DATE=` | clear one day so Airflow runs it again |
| `make up` / `history` / `extract` / `check` | Postgres, generate days, extract to bronze, count check |
| `make silver` | Spark bronze -> silver for START..END on the local lake |
| `make dbt` / `dbt-debug` / `freshness` | dbt build, connection check, source freshness |
| `make revenue DATE=` / `quality DATE=` | revenue check, quarantine share check |
| `make demo-break DATE=` / `demo-fix DATE=` | failure demo |
| `make test` / `lint` | pytest, ruff |
| `make reset` | wipe Postgres, Airflow history, local lake and warehouse |
