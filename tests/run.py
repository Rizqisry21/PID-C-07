"""Run fast tests or verify a fresh, isolated AquaGuard Compose project."""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
HISTORY_START = date(2026, 11, 20)
HISTORY_RUN = "w5-history"
SHORT_RUN = "w3-backfill-check"

WAIT_FOR_LOAD = """
import sqlite3, sys, time
from contextlib import closing

run = sys.argv[1]
with closing(sqlite3.connect("file:/data/airflow.db?mode=ro", uri=True)) as db:
    deadline = time.monotonic() + 420
    while time.monotonic() < deadline:
        row = db.execute(
            "SELECT state FROM task_instance WHERE dag_id = 'aquaguard_daily' "
            "AND run_id = ? AND task_id = 'load'", (run,),
        ).fetchone()
        if row and row[0] == "success":
            print(f"Airflow load {run}: success")
            break
        if row and row[0] in {"failed", "skipped", "upstream_failed"}:
            sys.exit(f"Airflow load {run}: {row[0]}")
        time.sleep(4)
    else:
        sys.exit(f"Airflow load {run} timed out; last state: {row}")
"""

WAIT_FOR_LIVE = """
import sys, time
from aquaguard.verify_w5 import api

full_window = "--full-ten-minute" in sys.argv[1:]
deadline = time.monotonic() + (1300 if full_window else 380)
while time.monotonic() < deadline:
    live = api("live")
    if live["run_id"]:
        start = int(live["run_id"].split("-")[1])
        # Use the next UTC bucket so its start follows simulator startup.
        complete_window_end = (start // 600 + 2) * 600
        if full_window and live["event_second"] >= complete_window_end:
            print(live["run_id"])
            break
        if not full_window and live["event_second"] >= start + 300:
            print(f'{live["run_id"]}: live event time reached the five-minute mark')
            break
    time.sleep(4)
else:
    if full_window:
        sys.exit("Live telemetry did not complete a ten-minute UTC window")
    sys.exit("Live telemetry did not reach five minutes of event time")
"""


def command(args, *, env, timeout=120, capture=False):
    result = subprocess.run(args, cwd=ROOT, env=env, text=True, timeout=timeout,
                            stdout=subprocess.PIPE if capture else None)
    if result.returncode and result.stdout:
        print(result.stdout, flush=True)
    result.check_returncode()
    return result.stdout


def step(label, action, *args, **kwargs):
    print(f"[RUN] {label}", flush=True)
    start = time.monotonic()
    result = action(*args, **kwargs)
    print(f"[PASS] {label} ({time.monotonic() - start:.1f}s)", flush=True)
    return result


def unit():
    env = {key: value for key, value in os.environ.items() if key != "PYTHONOPTIMIZE"}
    env["PYTHONPATH"] = str(ROOT / "src")
    step("Unit tests", command, [sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests", "-v"], env=env)


def integration(full_ten_minute=False):
    project = "aquaguard-test-" + uuid4().hex[:12]
    directory = ROOT / "runtime" / "tests" / project
    directory.mkdir(parents=True)
    env_file = directory / "test.env"
    env_file.write_text("", encoding="utf-8")
    override = directory / "compose.test.yml"
    services = {
        "bridge": "worker", "raw-writer": "worker", "simulator": "worker", "checkpoint": "worker",
        "spark": "spark", "airflow": "airflow", "dashboard": "dashboard",
    }
    lines = ["services:"]
    for service, image in services.items():
        lines.extend((f"  {service}:", f"    image: {project}-{image}"))
        if service == "dashboard":
            lines.append("    ports: !reset []")
    override.write_text("\n".join(lines) + "\n", encoding="utf-8")
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("COMPOSE_", "SIM_", "MYSQL_"))
           and key not in {"DASHBOARD_PORT", "LIVE_LATENESS_SECONDS"}}
    prefix = ["docker", "compose", "-p", project, "--env-file", str(env_file),
              "-f", str(ROOT / "docker-compose.yml"), "-f", str(override)]

    def compose(*args, **kwargs):
        return command([*prefix, *args], env=env, **kwargs)

    def load(run, day, days):
        conf = json.dumps({"run_id": HISTORY_RUN, "date": day.isoformat(), "days": days})
        compose("exec", "-T", "airflow", "airflow", "dags", "trigger", "aquaguard_daily",
                "--run-id", run, "--conf", conf, "-o", "json")
        compose("exec", "-T", "airflow", "python", "-c", WAIT_FOR_LOAD, run, timeout=430)

    def fingerprint():
        digest = compose("exec", "-T", "airflow", "python", "-m", "aquaguard.verify_w5",
                         "--fingerprint", capture=True).strip()
        if not re.fullmatch("[0-9a-f]{64}", digest):
            raise RuntimeError("Warehouse verifier did not return a SHA-256 fingerprint")
        return digest

    def retry_partition():
        before = fingerprint()
        load("test-retry", HISTORY_START + timedelta(days=1), 1)
        after = fingerprint()
        if after != before:
            raise RuntimeError(f"Warehouse fingerprint changed after retry: {before} -> {after}")
        print(f"Unchanged warehouse SHA-256 {after}", flush=True)

    def verify_full_window(run_id):
        report = compose("run", "--rm", "--no-deps", "checkpoint", "--run-id", run_id,
                         "--full-ten-minute", capture=True)
        print(report.strip(), flush=True)
        observed = json.loads(report)["live"]["ten_minute_window_observed_seconds"]
        if observed != 600:
            raise RuntimeError(f"Expected 600 observed seconds in the full window, got {observed}")

    print(f"Test project: {project}\nTest configuration: {directory}", flush=True)
    config = json.loads(compose("--profile", "verify", "config", "--format", "json", capture=True))
    scoped = [*config["volumes"].values(), *config["networks"].values()]
    if (config["name"] != project
            or any(item.get("external") or not item["name"].startswith(project + "_") for item in scoped)
            or any(service.get("ports") for service in config["services"].values())
            or any(config["services"][service]["image"] != f"{project}-{image}"
                   for service, image in services.items())):
        raise RuntimeError("Test Compose must use isolated volumes, network and build tags with no published ports")
    step("Build test images", compose, "build", timeout=900)
    try:
        step("Start isolated pipeline", compose, "up", "-d", "--no-build", "--wait", "--wait-timeout", "180",
             timeout=210)
        step("Archive 300-second demo backfill", compose, "run", "--rm", "--no-deps", "simulator",
             "backfill", "--scenario", "demo", "--start", HISTORY_START.isoformat(), "--seconds", "300",
             "--run-id", SHORT_RUN)
        step("Archive seven days of packed telemetry", compose, "run", "--rm", "--no-deps", "simulator",
             "backfill", "--packed", "--scenario", "history", "--start", HISTORY_START.isoformat(),
             "--days", "7", "--seed", "42", "--stuck-rate", "0.00025", "--run-id", HISTORY_RUN, timeout=420)
        step("Load seven days through Airflow", load, "test-seven-days", HISTORY_START, 7)
        step("Retry one warehouse day and compare all facts", retry_partition)
        step("Wait for live scenario", compose, "exec", "-T", "airflow", "python", "-c", WAIT_FOR_LIVE, timeout=390)
        step("W3 Kafka, raw archive and Spark checks", compose, "run", "--rm", "--no-deps", "checkpoint",
             "--backfill-run", SHORT_RUN)
        step("W5 availability, quality, warehouse and alert replay", compose, "exec", "-T", "airflow",
             "python", "-m", "aquaguard.verify_w5")
        if full_ten_minute:
            run_id = step("Wait for a complete ten-minute UTC window", compose, "exec", "-T",
                          "airflow", "python", "-c", WAIT_FOR_LIVE, "--full-ten-minute",
                          timeout=1315, capture=True).strip()
            step("Verify all 600 seconds in the Spark window", verify_full_window, run_id)
    finally:
        step("Stop test services and retain test volumes", compose, "stop")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("unit", "integration"))
    parser.add_argument("--full-ten-minute", action="store_true",
                        help="verify a complete ten-minute UTC window during integration")
    args = parser.parse_args()
    if args.full_ten_minute and args.suite != "integration":
        parser.error("--full-ten-minute requires the integration suite")
    try:
        if args.suite == "unit":
            unit()
        else:
            integration(full_ten_minute=args.full_ten_minute)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"[FAIL] {args.suite}: {error}", file=sys.stderr)
        return 1
    print(f"[PASS] {args.suite} suite", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
