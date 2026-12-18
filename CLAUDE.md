# Retail Orders Lakehouse: notes for Claude Code

## What this is

A portfolio project for Anas Sheikh (Data Engineer, 16 months at TELUS Digital, job hunting in India).
A daily batch pipeline for a made-up online fashion store:

Postgres (shop) -> extract -> S3 bronze (Parquet) -> PySpark / AWS Glue -> S3 silver -> dbt (DuckDB) star schema + marts,
orchestrated by Airflow, infrastructure in Terraform, CI on GitHub Actions.

The point is to show, in a public repo, skills his work history can't: Airflow, dbt and data tests, hand-written PySpark,
AWS (S3, IAM, Glue) with Terraform, dimensional modelling, Docker and CI. It must stay small, finished and runnable,
and demo-able in 5 minutes.

## How we work

- Anas runs everything and needs to explain every file in interviews. Before writing a file, say in 2-3 lines what it
  does and why; after a step, tell him what to check. Prefer clear, plain code over clever code.
- One task at a time. Run it, check the "done when" condition below, then move on.
- Commit after each task passes with a message like `Day 2: dedupe bronze to silver`. Ask before pushing.
- Ask before anything that costs money or deletes data: `terraform apply` / `destroy`, Glue job or crawler runs,
  `make reset`, `docker compose down -v`, deleting S3 objects.
- Never commit `.env`, AWS keys or Terraform state (see `.gitignore`). CI must not need AWS credentials.
- Numbers in the README (rows, run times, number of tests, cost) must be measured, never invented.

## Environment

- Windows laptop, 16 GB RAM, WSL2 Ubuntu. The repo lives at `~/projects/retail-orders-lakehouse` (Linux home folder,
  not `/mnt/c`, which is much slower).
- Docker Desktop with WSL integration. Python virtual environment in `.venv` (`make venv`, then `source .venv/bin/activate`).
- Java 17 for PySpark. AWS region `ap-southeast-2` (Sydney): the account is an AWS Projects account whose guardrail blocks other regions. A $5 budget alert is set on the AWS account.
- Settings live in `.env` (copy from `.env.example`). `LAKE_URI=./lake` for local runs, `s3://<bucket>` after Terraform.

## Commands

```
make up        # Postgres 16 with the schema (docker compose)
make history   # generate 15 Nov - 14 Dec 2026 of shop activity
make extract   # extract the same dates to bronze
make check     # distinct keys in bronze = rows in Postgres, per table
make test      # pytest
make lint      # ruff
make reset     # wipe Postgres volume and the local lake (ask first)
```

## Design decisions already made (keep them)

- Generator (`generator/`) is seeded by date, so a date always gives the same rows; `generated_days` makes reruns a no-op.
  It adds late payments (~3%), duplicate payment events (~1%), status moves, customer city/tier changes (for SCD Type 2),
  price changes, and a few bad rows (qty <= 0, missing email).
- Extract (`extract/`): per-table windows recorded in `etl_watermarks`. A new date starts at the previous run's high
  watermark; a rerun reuses its recorded window; the watermark is saved only after the Parquet file is written.
  `order_items` has no `updated_at` and is pulled by its order's `order_ts`.
- Bronze layout: `bronze/<table>/dt=YYYY-MM-DD/part-000.parquet`, fixed pyarrow schemas, rows sorted by primary key.

## Plan and status

Day 1 is done (15 Dec 2026): full run local and on S3, `make check` ok for all five tables
(customers 2456, products 300, orders 15075, order_items 26301, payments 15198), 12 tests pass,
a rerun of all 30 dates reproduced the same counts. Bucket: `retail-lakehouse-27c7e3` in ap-southeast-2.
Day 2 local part is done (18 Dec 2026): `spark/bronze_to_silver.py` + 7 Spark tests (19 tests total);
`make silver` runs 30 days in ~35 s on the local lake, silver + quarantine = bronze for all tables
(65 bad_qty, 143 duplicate_payment_event). Rules work within one dt; latest-version-across-dates is dbt's job.
Local Spark is 4.1 on Python 3.14; Glue 5.0 is Spark 3.5, so avoid 4.x-only APIs.
Day 2 Glue part is done (19 Dec 2026): AWS lifted the account block on Glue (Support case from 18 Dec).
`terraform apply` created job `retail-bronze-to-silver` and crawler `retail-silver`. Glue 5.0 run for
2026-12-14 on S3 bronze: 86 s, 2 x G.1X, 172 DPU-seconds (~$0.02); counts match local exactly
(customers 44, products 2, orders 1553, order_items 889 + 2 bad_qty, payments 504 + 5 duplicates).
Crawler: 45 s, 5 tables `silver_<table>` in database `retail_lakehouse`, partitioned by dt
(orders has 29 partitions on S3: 15 Nov is empty in the all-at-once Day 1 extract).
Local silver and quarantine were uploaded to S3 (`aws s3 sync`) so dbt can read them meanwhile.

Day 3 is done (18 Dec 2026): dbt 1.12 + dbt-duckdb in `dbt/`, reading silver on S3 (DuckDB credential_chain
secret, so keys never appear in profiles or logs). `make dbt` = PASS 50, WARN 1 (25 customers without email,
severity warn on purpose). Revenue for 15 Nov, 1 Dec and 14 Dec matches Postgres exactly (`make revenue DATE=`).
Incremental rerun of fct_order_items processes 1808 rows (last 2 dates). Customer snapshot has no history yet:
bronze holds only each customer's final state because all 30 days were generated before extracting;
history appears once Airflow runs day by day (Day 4).

Day 4 is done (18 Dec 2026): Airflow 3.4.1, LocalExecutor, behind the compose profile `airflow`
(`make airflow-up`, UI http://localhost:8080, airflow / airflow). Image `retail-airflow:3.4.1` = official image
+ Java 21 (the base is Debian trixie, no Java 17) + project packages in `/opt/project-venv`; the repo is mounted
at `/opt/project`. Airflow writes to the local `./lake` and uses dbt target `local` (no AWS keys in Airflow);
the laptop's `make dbt` still uses target `s3`. DAG `retail_daily` has `end_date` 14 Dec 2026 (the demo data
ends there) and runs history through `make backfill` (`--reprocess-behavior` is required with depends_on_past).
After `make reset`, the 30-day backfill was green in 26 min (51 s per day on average); dim_customer has 3106
versions for 2456 customers (650 later versions, up to 5). Rerun of all 30 days: the 24 lake and warehouse
tables were identical (rows and content hash). Extract now keeps an older date's bronze file on rerun once later
dates exist (the source has moved on; re-pulling would lose rows). Quality gate `check_quality` (max 5%
quarantine per table per day; normal days peak at 2.2%) runs before dbt. Failure demo: `make demo-break DATE=2026-12-14`,
`make rerun DATE=2026-12-14` -> order_items 33.9% quarantined, check_quality failed, dbt skipped, line in
`alerts/alerts.log`; `make demo-fix` + rerun -> green and identical to before.
S3 still holds the Day 1-3 lake (all-at-once extract); the Airflow lake with history is only local so far.
Day 5 is done (19 Dec 2026): `.github/workflows/ci.yml` runs ruff, pytest and the pipeline on 3 days
(empty Postgres service, local lake via absolute LAKE_URI, dbt target local, no AWS keys): first GitHub run
green in 120 s (install 46 s, Spark 20 s, tests 19 s, dbt 8 s). README rewritten with mermaid architecture,
DAG and lineage diagrams, 3-command quickstart, quality checks, design decisions, measured numbers, 100x,
limitations. Makefile: dbt gets an absolute local lake path; `up`/`airflow-up` use --wait; `backfill`
reserializes and unpauses the DAG first. A visual guide for Anas (BigQuery comparisons, interview Q&A)
is a private claude.ai artifact: https://claude.ai/artifact/TnswJNsWqVZfsbrZsTFcVJ
Screenshots (Airflow grid, alert) are not in the README yet: they need a browser, so Anas can add them.
Next: Day 6 (walkthrough of each file with Anas, mock interview).

- [x] **Day 1: source and bronze.** `make up && make history && make extract && make check && make test`.
  Done when `make check` shows `ok` for all five tables and rerunning a date changes nothing.
  Then `terraform apply` in `terraform/`, put the outputs in `.env`, and repeat the extract against S3.
- [x] **Day 2: PySpark bronze -> silver, then AWS Glue.** `spark/bronze_to_silver.py`: cast types, trim and lowercase
  emails, keep the newest row per key with `ROW_NUMBER() OVER (PARTITION BY key ORDER BY updated_at DESC)`, send bad rows
  (qty <= 0, missing keys, duplicate payment events) to `quarantine/` with a reason column, write silver partitioned by
  `dt` with dynamic partition overwrite. pytest on tiny DataFrames. Then `terraform/glue.tf`: Glue service role, script
  uploaded to S3, a Glue Spark job and a crawler over `silver/` in a Glue Data Catalog database; run it for one date and
  compare with the local run. Done when tests pass, silver + quarantine rows = bronze rows, and Glue matches local.
  This day backs up "Glue" on Anas's resume, so don't skip the Glue part. Glue runs cost cents each: run it a handful
  of times only.
- [x] **Day 3: dbt.** dbt-duckdb reading silver from S3 (httpfs). Staging models, a customers snapshot (SCD Type 2 on
  city and tier), `dim_customer`, `dim_product`, `dim_date`, `fct_payments`, incremental `fct_order_items` (unique key
  `order_item_id`, one-day lookback), marts `mart_daily_sales`, `mart_customer_ltv`, `mart_delivery_sla`. Tests: unique,
  not_null, relationships, accepted_values on status, line amount = qty x unit price, source freshness. Done when
  `dbt build` passes and one day's revenue matches a hand-written query on Postgres.
- [x] **Day 4: Airflow.** Official docker-compose cut down to LocalExecutor; image adds Java, PySpark, and dbt in its own
  venv. DAG `retail_daily`: generate -> extract (TaskGroup, one task per table) -> bronze_to_silver -> dbt build ->
  row-count check, all using `{{ ds }}`. Retries, task timeouts, `on_failure_callback` alert. Done when a 30-day backfill
  is green, a rerun changes nothing, and a failure demo (bad-row spike -> test fails -> alert -> fix -> rerun) works.
- [x] **Day 5: CI and README.** GitHub Actions: ruff, pytest, `dbt build` on a small seed in local DuckDB, no AWS keys.
  README with architecture, 3-command quickstart, design decisions, data-quality checks, "what changes at 100x",
  measured numbers, screenshots (Airflow grid, alert, dbt lineage).
- [ ] **Day 6: understanding.** Walk through each file with Anas; mock interview on the project.

Stretch, only after Day 5: Debezium + Kafka (Redpanda) CDC lane into `bronze_cdc/`.
