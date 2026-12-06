from datetime import date, timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import get_current_context


@dag(
    dag_id="aquaguard_daily", schedule="5 0 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False, max_active_runs=1,
)
def daily():
    @task(retries=1, retry_delay=timedelta(minutes=1))
    def load():
        from aquaguard.etl import load_days

        context = get_current_context()
        run = context["dag_run"]
        config = run.conf or {}
        day = (
            date.fromisoformat(config["date"]) if "date" in config
            else context["data_interval_end"].in_timezone("UTC").date() - timedelta(days=1)
        )
        loaded = load_days(day, int(config.get("days", 1)), config.get("run_id"))
        if not loaded:
            if config:
                raise ValueError(f"No source telemetry for {day}")
            raise AirflowSkipException(f"No archived telemetry for {day}")
        return loaded

    load()


daily()
