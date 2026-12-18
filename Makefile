# Shortcuts for the commands you run most. Override dates like: make history START=2026-11-15 END=2026-12-14
START ?= 2026-11-15
END   ?= 2026-12-14

.PHONY: venv up down psql history extract check silver dbt-debug dbt freshness revenue airflow-up airflow-down backfill rerun quality demo-break demo-fix test lint reset

venv:            ## create the virtual environment and install packages
	python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt

up:              ## start Postgres
	docker compose up -d --wait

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
# A local lake path is made absolute first, because dbt runs from inside dbt/.
DBT = set -a && . ./.env && set +a \
	&& case "$$LAKE_URI" in s3://*) ;; *) LAKE_URI=$$(realpath -m "$$LAKE_URI") ;; esac \
	&& cd dbt && DBT_PROFILES_DIR=. dbt

dbt-debug:       ## check dbt can reach DuckDB and S3
	$(DBT) debug

dbt:             ## dbt build: models, snapshot and tests, in dependency order
	$(DBT) build

freshness:       ## is silver recent enough? (warn after 1 day, error after 3)
	$(DBT) source freshness

revenue:         ## one day's revenue: dbt mart vs Postgres (DATE=YYYY-MM-DD)
	python -m scripts.check_revenue --date $(DATE)

airflow-up:      ## build the Airflow image (first time takes a few minutes) and start it: http://localhost:8080
	mkdir -p airflow/logs && docker compose --profile airflow up -d --build --wait

airflow-down:    ## stop Airflow and Postgres (data is kept in the volumes)
	docker compose --profile airflow down

AIRFLOW = docker compose --profile airflow exec -T airflow-scheduler airflow

backfill:        ## run retail_daily for START..END, one day at a time, in Airflow (~51 s per day)
	$(AIRFLOW) dags reserialize > /dev/null
	$(AIRFLOW) dags unpause retail_daily
	$(AIRFLOW) backfill create --dag-id retail_daily --from-date $(START) --to-date $(END) \
		--max-active-runs 1 --reprocess-behavior failed

rerun:           ## clear one day in Airflow so it runs again (DATE=YYYY-MM-DD)
	$(AIRFLOW) tasks clear retail_daily --start-date $(DATE) --end-date $(DATE) --yes

quality:         ## quarantine share per table for one day of the Airflow lake (DATE=YYYY-MM-DD)
	LAKE_URI=./lake python -m scripts.check_quality --date $(DATE)

demo-break:      ## failure demo: break 300 order lines of DATE in Postgres
	python -m scripts.demo_bad_rows --date $(DATE) --break

demo-fix:        ## failure demo: put them back
	python -m scripts.demo_bad_rows --date $(DATE) --fix

test:            ## unit tests
	pytest -q

lint:
	ruff check .

reset:           ## wipe Postgres and the local lake, to start over
	docker compose --profile airflow down -v && rm -rf lake dbt/retail.duckdb dbt/target alerts
