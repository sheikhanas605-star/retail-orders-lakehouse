# Shortcuts for the commands you run most. Override dates like: make history START=2026-11-15 END=2026-12-14
START ?= 2026-11-15
END   ?= 2026-12-14

.PHONY: venv up down psql history extract check silver dbt-debug dbt freshness revenue airflow-up airflow-down test lint reset

venv:            ## create the virtual environment and install packages
	python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt

up:              ## start Postgres
	docker compose up -d

down:            ## stop Postgres (data is kept in the volume)
	docker compose down

psql:            ## open a SQL prompt on the shop database
	docker compose exec postgres psql -U shop -d shop

history:         ## generate START..END in Postgres
	python -m generator.generate --start $(START) --end $(END)

extract:         ## extract START..END to bronze
	python -m extract.extract --start $(START) --end $(END)

check:           ## distinct keys in bronze = rows in Postgres?
	python -m scripts.check_counts


silver:          ## PySpark bronze -> silver + quarantine for START..END, on the local lake
	python -m spark.bronze_to_silver --start $(START) --end $(END) --lake ./lake


# dbt reads settings (LAKE_URI, AWS keys) from .env; set -a exports every variable it defines.
DBT = set -a && . ./.env && set +a && cd dbt && DBT_PROFILES_DIR=. dbt

dbt-debug:       ## check dbt can reach DuckDB and S3
	$(DBT) debug

dbt:             ## dbt build: models, snapshot and tests, in dependency order
	$(DBT) build

freshness:       ## is silver recent enough? (warn after 1 day, error after 3)
	$(DBT) source freshness

revenue:         ## one day's revenue: dbt mart vs Postgres (DATE=YYYY-MM-DD)
	python -m scripts.check_revenue --date $(DATE)

airflow-up:      ## build the Airflow image (first time takes a few minutes) and start it: http://localhost:8080
	mkdir -p airflow/logs && docker compose --profile airflow up -d --build

airflow-down:    ## stop Airflow and Postgres (data is kept in the volumes)
	docker compose --profile airflow down

test:            ## unit tests
	pytest -q

lint:
	ruff check .

reset:           ## wipe Postgres and the local lake, to start over
	docker compose down -v && rm -rf lake
