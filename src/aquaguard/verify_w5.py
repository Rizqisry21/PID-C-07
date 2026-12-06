import argparse
import hashlib
import json
import math
from datetime import date, timedelta
from urllib.request import urlopen

from aquaguard.monitor import DEFAULTS, PumpMonitor
from aquaguard.telemetry import event_second


def frame(flow=150, current=40, suction=1.15, peer=None, status="RUN", reason=None):
    return {
        "FT1": {"flow_m3h": flow}, "MT1": {
            "current_a": current, "motor_temp_c": 48, "status": status, "down_reason": reason,
        },
        "PT1": {"suction_bar": suction, "discharge_bar": 4},
        "PT2": {"suction_bar": suction if peer is None else peer, "discharge_bar": 4},
    }


def verify_monitor():
    monitor = PumpMonitor(DEFAULTS)
    for second in range(60):
        assert not monitor.step(second, frame())[1]
    assert not monitor.step(60, frame(flow=2))[1], "low flow alone"
    assert not monitor.step(61, frame(flow=2, current=13))[1]
    assert not monitor.step(63, frame(flow=2, current=13))[1], "gap resets debounce"
    assert not monitor.step(64, frame(flow=2, current=13))[1]
    assert monitor.step(65, frame(flow=2, current=13))[1] == [("DRY_RUN", 65, None)]
    copied = PumpMonitor(DEFAULTS, json.loads(json.dumps(monitor.snapshot())))
    for second in range(66, 105):
        assert not copied.step(second, frame(flow=2, current=13))[1], "recovery must not duplicate an active alert"
    for second in range(105, 114):
        assert not copied.step(second, frame())[1]
    assert copied.step(114, frame())[1] == [("DRY_RUN", 65, 114)]

    monitor = PumpMonitor(DEFAULTS)
    dry_transition = []
    for second in range(120):
        sample = frame() if second < 60 else frame(flow=2, current=13, suction=0.25)
        dry_transition.extend(monitor.step(second, sample)[1])
    assert dry_transition == [("DRY_RUN", 62, None)], dry_transition

    for suction, noise, should_alert in ((0.3, 0, False), (1.15, 70, False), (0.3, 70, True)):
        monitor = PumpMonitor(DEFAULTS)
        alerts = []
        for second in range(60):
            alerts.extend(monitor.step(second, frame(flow=150 + noise * (second % 2), suction=suction))[1])
        assert alerts == ([("CAVITATION", 44, None)] if should_alert else [])

    monitor = PumpMonitor(DEFAULTS)
    for second in range(45):
        suction = 1.15 + 0.04 * (second % 2)
        sample = frame(suction=suction, peer=0.3)
        if second in (0, 17):
            del sample["PT1"]["suction_bar"]
        reading, alerts, stuck = monitor.step(second, sample)
        assert not alerts
        assert stuck == ({"PT2"} if second >= 29 else set())
        if second >= 29:
            assert reading.suction == suction

    monitor = PumpMonitor(DEFAULTS)
    for second in range(45):
        sample = frame(suction=1.15 + 0.04 * (second % 2), peer=0.3)
        del sample["PT1"]["suction_bar"]
        assert not monitor.step(second, sample)[2], "stuck requires corroborating peer variation"

    monitor = PumpMonitor({**DEFAULTS, "dry_flow": 1.0})
    for second in range(65):
        sample = frame() if second < 60 else frame(flow=2, current=13)
        assert not monitor.step(second, sample)[1], "configured lower flow threshold must suppress the alert"


def verify_availability():
    from aquaguard.etl import DailyETL

    day = date(2026, 1, 1)
    first = DailyETL("fixture", day, DEFAULTS, {}, 10)
    last = first.end
    first.next_second = last - 4
    statuses = (
        (last - 4, "RUN", None), (last - 3, "DOWN", "PLANNED"),
        (last - 1, "DOWN", "UNPLANNED"),
    )
    for second, status, reason in statuses:
        first.buffers[second] = {"P01": {key: ("id", {}, item, None)
                                         for key, item in frame(status=status, reason=reason).items()}}
    first.reduce(())
    p01 = first.hourly[0]
    assert p01[3:8] == (1, 1, 1, 0, 3597)
    assert first.segments[0][-3:] == (last - 1, last, True)
    next_day = DailyETL("fixture", day + timedelta(days=1), DEFAULTS, {"down_at_midnight": ["P01"]}, 10)
    next_day.buffers[last] = {"P01": {"MT1": ("id", {}, {"status": "DOWN", "down_reason": "UNPLANNED"}, None)}}
    next_day.reduce(())
    assert next_day.segments[0][-3:] == (last, last + 1, False)


def verify_rules():
    verify_monitor()
    verify_availability()


def query(connection, sql, args=()):
    with connection.cursor() as cursor:
        cursor.execute(sql, args)
        return cursor.fetchall()


def api(endpoint):
    with urlopen(f"http://dashboard:8088/api/{endpoint}", timeout=8) as response:
        return json.load(response)


def verify_data(history_run):
    from aquaguard.archive import archive
    from aquaguard.etl import DAY, DailyETL, live_rows, midnight, utc
    from aquaguard.mysql import connect, thresholds

    historical = api(f"history?run={history_run}")
    live = api("live")
    with archive() as (_, raw), connect() as mysql:
        archive_meta = raw.database["backfill_runs"].find_one({"_id": history_run, "complete": True})
        assert archive_meta, "seven-day packed raw archive is incomplete"
        config = archive_meta["config"]
        assert config["seconds"] == 7 * DAY
        assert len(query(mysql, "SELECT pump_id FROM dim_machine")) == 5
        assert len(query(mysql, "SELECT device_id FROM dim_sensor")) == 20
        assert len(query(mysql, "SELECT code FROM dim_failure_type")) == 4
        totals = query(mysql, """
            SELECT COUNT(*) days,SUM(raw_deliveries) deliveries,SUM(canonical_samples) samples
            FROM etl_day WHERE run_id=%s
        """, (history_run,))[0]
        assert totals["days"] == 7 and int(totals["samples"]) == 7 * DAY * 20
        assert int(totals["deliveries"]) == archive_meta["deliveries"]
        assert query(mysql, "SELECT COUNT(*) n FROM fact_machine_hourly WHERE run_id=%s", (history_run,))[0]["n"] == 840

        assert len(historical["availability"]) == 35
        for item in historical["availability"]:
            eligible = item["run_seconds"] + item["unplanned_seconds"]
            assert item["unknown_seconds"] + eligible + item["planned_seconds"] + item["idle_seconds"] == DAY
            assert math.isclose(item["availability"], item["run_seconds"] / eligible, rel_tol=0, abs_tol=1e-8)
        expected = {"P02": ("DRY_RUN", 3600), "P04": ("CAVITATION", 7200)}
        found = {(row["pump_id"], row["code"]): row["opened"] for row in historical["alerts"]}
        assert len(found) == len(historical["alerts"]) == 2, found
        trips = {row["pump_id"]: row["trip"] for row in query(mysql, """
            SELECT pump_id,MIN(started) trip FROM fact_downtime_event WHERE run_id=%s GROUP BY pump_id
        """, (history_run,))}
        for fault in config["faults"]:
            if fault["pump"] in expected:
                code, downtime = expected[fault["pump"]]
                trip = config["start"] + fault["start"] + fault["duration"]
                assert trips[fault["pump"]] == trip
                assert config["start"] + fault["start"] <= found[fault["pump"], code] < trip
                row = next(item for item in historical["ranking"] if item["pump_id"] == fault["pump"])
                assert row["downtime_seconds"] == downtime and row["alerts"] == 1
        planned = [item for item in historical["availability"] if item["planned_seconds"]]
        assert len(planned) == 1 and planned[0]["planned_seconds"] == 1800 and planned[0]["availability"] == 1
        quality = {row["issue"]: row for row in historical["quality"]}
        for issue in ("missing", "spike", "duplicate", "late"):
            row = quality[issue]
            assert row["detected"] == row["matched"] == row["injected"] > 0, row
        stuck = quality["stuck"]
        assert 0 < stuck["matched"] <= stuck["detected"] and stuck["matched"] < stuck["injected"], stuck

        run_id = live["run_id"]
        assert run_id and live["age_seconds"] <= 30 and len(live["pumps"]) == 5
        assert any(row["target_id"] == "ST01" and row["minutes"] == 1 for row in live["windows"])
        first = raw.find_one({"source": "live", "run_id": run_id}, sort=[("event_time", 1)])
        first_sec = int(first["event_time"].replace(tzinfo=utc(0).tzinfo).timestamp())
        assert live["event_second"] >= first_sec + 280, "wait for both controlled live failures"
        expected_live = {(a["pump"], a["code"]): a["opened"] for a in live["alerts"]}
        assert len(expected_live) == len(live["alerts"]) == 2, live["alerts"]
        late_seconds = 10
        day = utc(first_sec).date()
        assert first_sec + 280 < midnight(day + timedelta(days=1)), "use a demo run within one UTC day"
        replay = DailyETL(run_id, day, thresholds(mysql), {}, late_seconds)
        initial = first_sec + 300
        replay_rows = [
            row for row in live_rows(raw, run_id, first_sec, initial)
            if row[0] < initial and row[1] and row[0] - event_second(row[1]["timestamp"]) <= late_seconds
        ]
        replay.reduce(replay_rows)
        replayed = {(row[2], row[4]): row[5] for row in replay.alerts}
        assert expected_live == replayed, (expected_live, replayed)
        live_trips = {}
        for _, record, *_ in replay_rows:
            if record["device_type"] == "motor" and record["data"].get("down_reason") == "UNPLANNED":
                pump = record["machine_id"]
                second = event_second(record["timestamp"])
                live_trips[pump] = min(live_trips.get(pump, second), second)
        assert first_sec + 90 <= expected_live["P02", "DRY_RUN"] < live_trips["P02"]
        assert first_sec + 100 <= expected_live["P04", "CAVITATION"] < live_trips["P04"]
        return {"history_hours": 840, "historical_deliveries": archive_meta["deliveries"],
                "quality": quality, "history_alarms": historical["alerts"], "live_run": run_id,
                "live_age_seconds": live["age_seconds"], "live_alarms": live["alerts"],
                "live_trips": live_trips, "replayed_alarms": len(replayed)}


def fingerprint(run):
    from aquaguard.mysql import connect

    order = {
        "etl_day": "calendar_date",
        "fact_machine_hourly": "pump_id,hour_start",
        "fact_downtime_event": "pump_id,started",
        "fact_alert": "pump_id,code,opened",
        "data_quality_daily": "calendar_date,issue",
    }
    with connect() as connection:
        rows = {table: query(connection, f"SELECT * FROM {table} WHERE run_id=%s ORDER BY {keys}", (run,))
                for table, keys in order.items()}
    assert len(rows["etl_day"]) == 7 and len(rows["fact_machine_hourly"]) == 840
    return hashlib.sha256(json.dumps(rows, sort_keys=True, default=str).encode()).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--history-run", default="w5-history")
    parser.add_argument("--rules-only", action="store_true")
    parser.add_argument("--fingerprint", action="store_true")
    args = parser.parse_args()
    if args.fingerprint:
        print(fingerprint(args.history_run))
        return
    verify_rules()
    result = {"rule_fixtures": "passed"}
    if not args.rules_only:
        result.update(verify_data(args.history_run))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
