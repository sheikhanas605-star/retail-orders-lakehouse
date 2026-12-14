# Retail Orders Lakehouse

A daily batch pipeline for a made-up online fashion store: Postgres → S3 data lake (bronze, silver) → dbt star schema, orchestrated by Airflow, with infrastructure in Terraform.

> **Status: in progress.** The Day 1 code (source database and extract to bronze) is in the repo; PySpark and AWS Glue, dbt, Airflow and CI follow.

## Architecture

```
Postgres (shop)  --extract-->  S3 bronze/  --PySpark / Glue-->  S3 silver/  --dbt-->  star schema + marts
   ^ generator                 Parquet, one folder              typed, deduped,       (DuckDB)
     adds a day                per table per day                bad rows quarantined
                         \___________________ Airflow DAG: retail_daily ___________________/
```

| Layer | What it holds |
|---|---|
| Source | Five Postgres tables: `customers`, `products`, `orders`, `order_items`, `payments` |
| Bronze | Each day's changed rows, exactly as pulled: `bronze/<table>/dt=YYYY-MM-DD/` |
| Silver | Typed, latest version of each row; bad rows go to `quarantine/` *(Day 2)* |
| Gold | Facts, dimensions with SCD Type 2 history, and three marts, all tested in dbt *(Day 3)* |

## The data

`generator/` adds one day of activity per run, seeded by the date, so the same date always produces the same rows:

- about 500 orders a day with 1–4 items each, and their payments
- about 20% of open orders move one status forward (placed → shipped → delivered; some are cancelled or returned)
- about 1% of customers change city or tier, and a few product prices change
- about 3% of payments arrive a day late, and about 1% are sent twice
- a few bad rows on purpose: zero or negative quantities, customers with no email

A day already generated is skipped, so reruns and backfills never add rows twice.

## How the extract works

`extract/extract.py` pulls each table's changed rows for a run date and writes them to bronze as Parquet.

- **Watermarks.** `etl_watermarks` records the exact time window each table used for each date. A new date starts where the last run stopped and ends at midnight after the run date, so skipped days are covered by the next run.
- **Safe reruns.** Running a date again reuses its recorded window, empties that date's folder and writes the same rows again. Nothing is duplicated.
- **Watermark last.** The window is saved only after the file is written, so a crash part-way through simply reruns.
- **`order_items` has no `updated_at`.** Items never change after an order is placed, so they are pulled by their order's `order_ts`.

## Run it (Day 1)

Needs Docker, Python 3.11+, and (for S3) Terraform and AWS credentials.

```bash
cp .env.example .env              # local lake to start: LAKE_URI=./lake
make venv && source .venv/bin/activate
make up                           # Postgres 16 with the schema
make history                      # 30 days of shop activity, 15 Nov to 14 Dec 2026
make extract                      # the same 30 days to bronze
make check                        # every Postgres row is in bronze
make test                         # unit tests
```

To use S3 instead of a local folder:

```bash
cd terraform && terraform init && terraform apply
terraform output lake_uri                          # -> LAKE_URI in .env
terraform output pipeline_access_key_id            # -> AWS_ACCESS_KEY_ID
terraform output -raw pipeline_secret_access_key   # -> AWS_SECRET_ACCESS_KEY
```

Terraform creates a private, encrypted bucket that deletes bronze files after 30 days, and an IAM user whose policy reaches only that bucket.

## Repo layout

```
sql/schema.sql           source tables, generated_days, etl_watermarks
generator/rows.py        pure row-building functions (unit tested)
generator/generate.py    writes a day to Postgres in one transaction
extract/windows.py       watermark window logic (unit tested)
extract/extract.py       Postgres -> bronze Parquet, local or S3
scripts/check_counts.py  bronze vs Postgres check
terraform/               S3 bucket, IAM user and policy
tests/                   pytest
```

## Roadmap

- [ ] Day 1: source database, generator, extract to bronze, Terraform for S3 (code written, first full run next)
- [ ] Day 2: PySpark bronze → silver with tests, and the same job on AWS Glue
- [ ] Day 3: dbt star schema, SCD Type 2 snapshot, tests and marts
- [ ] Day 4: Airflow DAG with retries, alerts and a 30-day backfill
- [ ] Day 5: GitHub Actions CI, final README with measured numbers
