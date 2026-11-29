"""How this actually sits in a DAG.

The point of the placement below: the check runs *between* the load and anything
that reads the loaded table, not at the end of the DAG. A quality check that runs
last tells you the report you already published is wrong.

A BashOperator rather than a PythonOperator, because the exit code is the
interface and a subprocess boundary means a crash inside the checker cannot take
the scheduler's worker with it.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DRIFT = "/opt/airflow/dags/contract-drift"

# Written to a node-exporter textfile directory, so the findings reach Prometheus
# whether or not anyone reads the task log. Gating on the exit code and exporting
# the detail are two different jobs; doing only the first means every suspect
# finding dies in a log nobody opens.
TEXTFILE = "/var/lib/node_exporter/textfile_collector/contract_drift.prom"

default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "learner_events_daily",
    start_date=datetime(2026, 11, 1),
    schedule="0 3 * * *",
    catchup=False,
    default_args=default_args,
    tags=["learner_events"],
) as dag:

    extract = BashOperator(
        task_id="extract",
        bash_command="echo 'upstream extract to /data/learner_events/{{ ds }}.csv'",
    )

    # Exit 1 fails this task and, because everything downstream depends on it,
    # stops the DAG. Exit 2 also fails it: a batch the checker could not evaluate
    # is unverified, and continuing on unverified data is the thing this exists
    # to prevent.
    contract = BashOperator(
        task_id="contract_check",
        bash_command=(
            f"python {DRIFT}/drift/cli.py"
            f" --contract {DRIFT}/contracts/learner_events.yml"
            " --batch /data/learner_events/{{ ds }}.csv"
            " --run-date {{ ds }}"
            f" --baseline /data/learner_events/baseline.jsonl"
            f" --metrics {TEXTFILE}"
            " --record"
        ),
    )

    # Separately: retries. One retry above is deliberate and two would be wrong.
    # A contract break is not transient, so retrying it three times just delays
    # the alert by fifteen minutes and fills the log with identical findings.
    transform = BashOperator(
        task_id="transform",
        bash_command="echo 'dbt run --select learner_events+'",
    )

    publish = BashOperator(
        task_id="publish_dashboards",
        bash_command="echo 'refresh BI extracts'",
    )

    extract >> contract >> transform >> publish
