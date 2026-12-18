"""retail_daily: one shop day through the whole pipeline.

    generate -> extract (one task per table) -> bronze_to_silver -> check_quality -> dbt build -> checks

Every task works on the run's date, {{ ds }}, and every step is idempotent, so rerunning a
day (clearing it in the UI) gives the same result. Days run strictly in order
(max_active_runs=1, depends_on_past) because the extract watermarks and the customer
snapshot (SCD Type 2) both need yesterday to be finished before today starts.

The tasks call the same commands you run by hand (python -m ..., dbt build), using the
project venv baked into the image. Lake: /opt/project/lake (the repo's ./lake folder).
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import urllib.request
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, TaskGroup

PROJECT = "/opt/project"
PY = "/opt/project-venv/bin/python"
DBT = "/opt/project-venv/bin/dbt"
TABLES = ["customers", "products", "orders", "order_items", "payments"]
ALERTS_FILE = Path(PROJECT) / "alerts" / "alerts.log"

log = logging.getLogger(__name__)


def alert_on_failure(context) -> None:
    """Called once a task has failed for good (after its retries).

    Writes one line to alerts/alerts.log, and posts it to ALERT_WEBHOOK_URL (Slack or
    Teams incoming webhook) when that is set. A real team would page someone here.
    """
    ti = context["ti"]
    message = (
        f"{dt.datetime.now(dt.UTC):%Y-%m-%d %H:%M:%S} UTC  FAILED  dag={ti.dag_id} "
        f"task={ti.task_id} ds={context['ds']} try={ti.try_number}  error={context.get('exception')}"
    )
    log.error("ALERT: %s", message)
    ALERTS_FILE.parent.mkdir(exist_ok=True)
    with ALERTS_FILE.open("a") as f:
        f.write(message + "\n")

    webhook = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook:
        body = json.dumps({"text": message}).encode()
        request = urllib.request.Request(webhook, data=body, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(request, timeout=10)


def python_task(task_id: str, args: str, timeout_minutes: int, **kwargs) -> BashOperator:
    """A task that runs `python -m <args>` from the repo folder with the project venv."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT} && {PY} -m {args}",
        execution_timeout=dt.timedelta(minutes=timeout_minutes),
        **kwargs,
    )


default_args = {
    "owner": "anas",
    "depends_on_past": True,            # today waits for yesterday's same task to succeed
    "retries": 1,                       # one retry for blips (database restart, slow disk)
    "retry_delay": dt.timedelta(seconds=30),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="retail_daily",
    description="Postgres -> bronze -> silver -> dbt star schema, one day per run",
    schedule="@daily",
    start_date=dt.datetime(2026, 11, 15, tzinfo=dt.UTC),
    # The demo shop's data ends on 14 Dec 2026, so the schedule stops there too; without it,
    # unpausing would start generating "today". Remove end_date to run it every day for real.
    end_date=dt.datetime(2026, 12, 14, tzinfo=dt.UTC),
    catchup=False,                      # history is loaded with a backfill, on purpose
    max_active_runs=1,
    default_args=default_args,
    doc_md=__doc__,
    tags=["retail"],
) as dag:
    generate = python_task("generate", "generator.generate --date {{ ds }}", timeout_minutes=10)

    with TaskGroup("extract") as extract:
        for table in TABLES:
            python_task(table, f"extract.extract --date {{{{ ds }}}} --tables {table}", timeout_minutes=10)

    bronze_to_silver = python_task(
        "bronze_to_silver", "spark.bronze_to_silver --date {{ ds }}", timeout_minutes=20
    )

    # Quality gate: stop before dbt if the day's quarantine share spikes (bad source data),
    # so a broken day never reaches the marts. No retries: bad data does not fix itself.
    check_quality = python_task(
        "check_quality", "scripts.check_quality --date {{ ds }}", timeout_minutes=5, retries=0
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT}/dbt && DBT_PROFILES_DIR=. {DBT} --no-use-colors build",
        execution_timeout=dt.timedelta(minutes=20),
    )

    # Checks: no retries, a wrong number does not fix itself.
    check_counts = python_task("check_counts", "scripts.check_counts", timeout_minutes=5, retries=0)
    check_revenue = python_task(
        "check_revenue", "scripts.check_revenue --date {{ ds }}", timeout_minutes=5, retries=0
    )

    generate >> extract >> bronze_to_silver >> check_quality >> dbt_build >> [check_counts, check_revenue]
