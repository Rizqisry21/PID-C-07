import sqlite3
from contextlib import closing
from datetime import datetime, timezone


def main():
    # SequentialExecutor runs the ETL in the foreground. During a task, its
    # LocalTaskJob heartbeat takes over until the scheduler can heartbeat again.
    with closing(sqlite3.connect("file:/data/airflow.db?mode=ro", uri=True, timeout=3)) as db:
        heartbeat = db.execute("""
            SELECT MAX(latest_heartbeat) FROM job
            WHERE state='running' AND job_type IN ('SchedulerJob', 'LocalTaskJob')
        """).fetchone()[0]
    if not heartbeat:
        raise SystemExit("Airflow has no running heartbeat")
    age = datetime.now(timezone.utc) - datetime.fromisoformat(heartbeat).replace(tzinfo=timezone.utc)
    if age.total_seconds() >= 60:
        raise SystemExit("Airflow heartbeat stale")


if __name__ == "__main__":
    main()
