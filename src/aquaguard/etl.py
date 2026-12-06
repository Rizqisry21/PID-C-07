import json
import logging
import os
import re
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import pandas as pd

from aquaguard.archive import archive
from aquaguard.monitor import PumpMonitor
from aquaguard.mysql import connect, thresholds
from aquaguard.packed import HOUR, read_chunks
from aquaguard.telemetry import MQTT_PREFIX, PUMPS, decode, envelope, event_second, valid_fields

DAY = 86400
MAX_DELAY = 60
INJECTIONS = ("missing", "duplicate", "spike", "late", "stuck")
UTC = timezone.utc


def midnight(day):
    return int(datetime.combine(day, time.min, UTC).timestamp())


def utc(second):
    return datetime.fromtimestamp(second, UTC)


def live_rows(raw, run_id, start, end):
    order = [("received_at", 1), ("kafka_partition", 1), ("kafka_offset", 1)]
    raw.create_index([("source", 1), ("run_id", 1), *order])
    manifest = {}
    filename = Path("/sim-data") / f"{run_id}.ndjson"
    if filename.exists():
        with filename.open(encoding="utf-8") as lines:
            for line in lines:
                try:
                    item = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if start - 2 <= event_second(item["received_at"]) < end + MAX_DELAY + 1:
                    manifest[item["delivery_id"]] = item["type"]
    criteria = {
        "source": "live", "run_id": run_id,
        "received_at": {"$gte": utc(start - 2), "$lt": utc(end + MAX_DELAY + 1)},
    }
    for row in raw.find(criteria).sort(order):
        record = decode(row["payload"]) if row["payload"] else None
        key = bytes(row["kafka_key"]).decode(errors="replace") if row["kafka_key"] else None
        yield row["received_at"].replace(tzinfo=UTC).timestamp(), record, (
            manifest.get(record.get("delivery_id")) if record else None
        ), key, row["mqtt_topic"]


def packed_rows(raw, run_id, start, end):
    for chunk in read_chunks(raw, run_id, start - 2, end + MAX_DELAY + 1):
        for arrived, record, tag in chunk:
            if start - 2 <= arrived < end + MAX_DELAY + 1:
                pump, device = record["machine_id"], record["device_id"]
                yield arrived, record, tag, pump, f"{MQTT_PREFIX}/{pump}/{device}"


class DailyETL:
    def __init__(self, run_id, day, limits, prior_state, late_seconds):
        self.run_id = run_id
        self.day = day
        self.start = midnight(day)
        self.end = self.start + DAY
        self.next_second = self.start
        self.limits = limits
        self.late_seconds = late_seconds
        self.monitors = {pump: PumpMonitor(limits, prior_state.get("monitor", {}).get(pump)) for pump in PUMPS}
        self.prior_down = set(prior_state.get("down_at_midnight", ()))
        self.buffers = {}
        self.device_clock = {}
        self.injected, self.detected, self.matched = Counter(), Counter(), Counter()
        self.raw_count = self.sample_count = 0
        self.status_rows = []
        self.hourly, self.alerts, self.segments = [], [], []
        self.open_down = {}

    def flag(self, issue, tag):
        self.detected[issue] += 1
        if issue == tag:
            self.matched[issue] += 1

    def collect(self, arrived, record, tag, key, topic):
        try:
            second = envelope(record, key, topic)
        except (ValueError, OverflowError):
            if self.start <= arrived < self.end:
                self.raw_count += 1
                self.flag("invalid_envelope", None)
            return
        if not self.start <= second < self.end:
            return
        self.raw_count += 1
        if tag:
            self.injected[tag] += 1
        machine, device, kind = record["machine_id"], record["device_id"], record["device_type"]
        lag = arrived - second
        if lag < -2:
            self.flag("future_timestamp", tag)
            return
        last = self.device_clock.get(device, second)
        if lag > 2 or second < last:
            self.flag("late", tag)
        self.device_clock[device] = max(second, last)
        if lag > self.late_seconds:
            self.flag("too_late_live", None)
        if lag > MAX_DELAY or second < self.next_second:
            self.flag("too_late_batch", None)
            return
        group = self.buffers.setdefault(second, {}).setdefault(machine, {})
        suffix = device.split("-")[1]
        earlier = group.get(suffix)
        if earlier:
            self.flag("transport_retry" if earlier[0] == record["delivery_id"] else "duplicate", tag)
            if earlier[1] != record["data"]:
                self.flag("conflicting_payload", None)
            return
        clean, issues = valid_fields(kind, record["data"])
        for issue in issues:
            self.flag("spike" if issue == "out_of_range" else issue, tag)
        self.sample_count += 1
        group[suffix] = record["delivery_id"], record["data"], clean, tag

    def advance(self, through):
        while self.next_second <= min(through, self.end - 1):
            second = self.next_second
            for pump, samples in self.buffers.pop(second, {}).items():
                point, alerts, stuck = self.monitors[pump].step(
                    second, {suffix: row[2] for suffix, row in samples.items()}
                )
                for suffix in stuck:
                    self.flag("stuck", samples[suffix][3])
                for code, opened, closed in alerts:
                    if closed is None:
                        self.alerts.append((self.run_id, self.day, pump, opened // HOUR * HOUR, code, opened))
                self.status_rows.append((pump, point.status, point.reason, point.current, point.flow))
                active = self.open_down.get(pump)
                if active and (active[1] != second or point.reason != "UNPLANNED"):
                    self.add_segment(pump, *active)
                    self.open_down.pop(pump)
                    active = None
                if point.reason == "UNPLANNED":
                    began = second != self.start or pump not in self.prior_down
                    self.open_down[pump] = (active[0] if active else second, second + 1, active[2] if active else began)
            if (second + 1) % HOUR == 0:
                self.add_hour(second // HOUR * HOUR)
                self.status_rows.clear()
            self.next_second += 1

    def add_segment(self, pump, start, end, begins):
        self.segments.append((self.run_id, self.day, pump, start // HOUR * HOUR, start, end, begins))

    def add_hour(self, hour):
        frame = pd.DataFrame(self.status_rows, columns=["pump", "status", "reason", "current", "flow"])
        groups = {pump: group for pump, group in frame.groupby("pump")}
        for pump in PUMPS:
            data = groups.get(pump, frame.iloc[:0])
            running = int(data.status.eq("RUN").sum())
            unplanned = int(data.reason.eq("UNPLANNED").sum())
            planned = int(data.reason.eq("PLANNED").sum())
            idle = int(data.status.eq("IDLE").sum())
            current, flow = data.current, data.flow
            n_current, n_flow = int(current.count()), int(flow.count())
            self.hourly.append((
                self.run_id, pump, hour, running, unplanned, planned, idle,
                HOUR - running - unplanned - planned - idle,
                float(current.mean()) if n_current else None,
                float(current.max()) if n_current else None,
                float(flow.mean()) if n_flow else None, n_current, n_flow,
            ))

    def reduce(self, rows):
        previous_arrival = None
        for arrived, record, tag, key, topic in rows:
            if arrived != previous_arrival:
                self.advance(int(arrived) - MAX_DELAY - 1)
                previous_arrival = arrived
            self.collect(arrived, record, tag, key, topic)
        self.advance(self.end - 1)
        for pump, segment in self.open_down.items():
            self.add_segment(pump, *segment)

    def load(self, connection, source):
        if not self.raw_count:
            return False
        end_state = {
            "monitor": {pump: monitor.snapshot() for pump, monitor in self.monitors.items()},
            "down_at_midnight": [pump for pump, segment in self.open_down.items() if segment[1] == self.end],
        }
        try:
            with connection.cursor() as cursor:
                cursor.execute("""
                    INSERT IGNORE INTO dim_machine SELECT * FROM aquaguard_master.pump
                """)
                cursor.execute("""
                    INSERT IGNORE INTO dim_sensor SELECT * FROM aquaguard_master.device
                """)
                cursor.executemany("INSERT IGNORE INTO dim_time VALUES (%s,%s,%s)",
                                   [(self.start + n * HOUR, self.day, n) for n in range(24)])
                for table in ("fact_downtime_event", "fact_alert", "data_quality_daily", "etl_day"):
                    cursor.execute(f"DELETE FROM {table} WHERE run_id=%s AND calendar_date=%s", (self.run_id, self.day))
                cursor.execute("""
                    DELETE FROM fact_machine_hourly WHERE run_id=%s AND hour_start>=%s AND hour_start<%s
                """, (self.run_id, self.start, self.end))
                cursor.executemany("INSERT INTO fact_machine_hourly VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                                   self.hourly)
                cursor.executemany("INSERT INTO fact_downtime_event VALUES (%s,%s,%s,%s,%s,%s,%s)", self.segments)
                cursor.executemany("INSERT INTO fact_alert VALUES (%s,%s,%s,%s,%s,%s)", self.alerts)
                cursor.executemany("INSERT INTO data_quality_daily VALUES (%s,%s,%s,%s,%s,%s)", [
                    (self.run_id, self.day, code, self.injected[code], self.detected[code], self.matched[code])
                    for code in sorted(set(INJECTIONS) | self.detected.keys())
                ])
                cursor.execute("INSERT INTO etl_day VALUES (%s,%s,%s,%s,%s,%s,%s)", (
                    self.run_id, self.day, source, self.raw_count, self.sample_count,
                    json.dumps(self.limits), json.dumps(end_state),
                ))
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        logging.info("Loaded %s %s: %d deliveries, %d samples, %d hourly rows, %d alerts",
                     self.run_id, self.day, self.raw_count, self.sample_count, len(self.hourly), len(self.alerts))
        return True


def load_days(day, days=1, run_id=None):
    if not 1 <= days <= 31 or day + timedelta(days=days) > datetime.now(UTC).date():
        raise ValueError("Provide 1–31 complete UTC dates")
    if run_id and not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", run_id):
        raise ValueError("Invalid run ID")
    late_seconds = int(os.environ.get("LIVE_LATENESS_SECONDS", "10"))
    processed = 0
    with archive() as (_, raw), connect() as connection:
        limits = thresholds(connection)
        packed = raw.database["backfill_runs"]
        for offset in range(days):
            target = day + timedelta(days=offset)
            start = midnight(target)
            end = start + DAY
            query = {"complete": True, "config.start": {"$lt": end},
                     "$expr": {"$gt": [{"$add": ["$config.start", "$config.seconds"]}, start]}}
            if run_id:
                query["_id"] = run_id
            backfill = packed.find_one(query, sort=[("config.start", -1)])
            if backfill:
                runs, source = [backfill["_id"]], "backfill"
            else:
                criteria = {"source": "live", "event_time": {"$gte": utc(start), "$lt": utc(end)}}
                if run_id:
                    criteria["run_id"] = run_id
                runs, source = raw.distinct("run_id", criteria), "live"
            for selected in sorted(runs):
                if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", selected):
                    continue
                with connection.cursor() as cursor:
                    cursor.execute("SELECT end_state,threshold_config FROM etl_day WHERE run_id=%s AND calendar_date=%s",
                                   (selected, target - timedelta(days=1)))
                    prior = cursor.fetchone()
                prior_state = json.loads(prior["end_state"]) if prior and json.loads(prior["threshold_config"]) == limits else {}
                transform = DailyETL(selected, target, limits, prior_state, late_seconds)
                extract = packed_rows if source == "backfill" else live_rows
                transform.reduce(extract(raw, selected, start, end))
                processed += transform.load(connection, source)
    return processed
