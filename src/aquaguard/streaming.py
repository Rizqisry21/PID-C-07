import hashlib
import json
import logging
import os
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import astuple
from itertools import groupby
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from aquaguard.monitor import DEFAULTS, PumpMonitor
from aquaguard.telemetry import KAFKA_TOPIC, PUMPS, STATION, decode, envelope, valid_fields

READY = Path("/tmp/spark.ready")
TEN_MINUTES = 600

SCHEMA = """
CREATE TABLE IF NOT EXISTS progress (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    batch_id INTEGER NOT NULL,
    broker_ms INTEGER NOT NULL
);
INSERT OR IGNORE INTO progress VALUES (1, -1, 0);
CREATE TABLE IF NOT EXISTS stream_offsets (
    kafka_partition INTEGER PRIMARY KEY,
    kafka_offset INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS samples (
    run_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    pump_id TEXT NOT NULL,
    event_second INTEGER NOT NULL,
    kind TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    fields TEXT NOT NULL,
    current_a REAL,
    flow_m3h REAL,
    PRIMARY KEY (run_id, device_id, event_second)
);
CREATE INDEX IF NOT EXISTS samples_by_event_time ON samples (event_second);
CREATE TABLE IF NOT EXISTS device_clock (
    run_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    event_second INTEGER NOT NULL,
    PRIMARY KEY (run_id, device_id)
);
CREATE TABLE IF NOT EXISTS quality_counts (
    run_id TEXT NOT NULL,
    issue TEXT NOT NULL,
    messages INTEGER NOT NULL,
    PRIMARY KEY (run_id, issue)
);
CREATE TABLE IF NOT EXISTS window_metrics (
    run_id TEXT NOT NULL,
    target_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    minutes INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    window_end INTEGER NOT NULL,
    avg_value REAL,
    max_value REAL,
    latest_value REAL,
    valid_seconds INTEGER NOT NULL,
    observed_seconds INTEGER NOT NULL,
    latest_reporting_pumps INTEGER,
    PRIMARY KEY (run_id, target_id, metric, minutes, window_start)
);
CREATE TABLE IF NOT EXISTS monitor_state (
    run_id TEXT NOT NULL, pump TEXT NOT NULL, state TEXT NOT NULL,
    PRIMARY KEY (run_id, pump)
);
CREATE TABLE IF NOT EXISTS live_alerts (
    run_id TEXT NOT NULL, pump TEXT NOT NULL, code TEXT NOT NULL,
    opened INTEGER NOT NULL, closed INTEGER,
    PRIMARY KEY (run_id, pump, code, opened)
);
CREATE TABLE IF NOT EXISTS pump_live (
    run_id TEXT NOT NULL, pump TEXT NOT NULL, event_second INTEGER NOT NULL,
    current REAL, flow REAL, suction REAL, discharge REAL, temperature REAL, status TEXT, reason TEXT,
    PRIMARY KEY (run_id, pump)
);
"""


def text(value):
    return bytes(value).decode("utf-8", errors="replace") if value is not None else None


def as_json(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def ingest(db, row, late_seconds, retained_after, quality):
    message = decode(bytes(row.value)) if row.value is not None else None
    candidate = message.get("run_id") if message else None
    run_id = candidate if isinstance(candidate, str) and candidate else "<unknown>"
    topic = next((text(item.value) for item in row.headers or () if item.key == "mqtt_topic"), None)
    try:
        second = envelope(message, text(row.key), topic)
    except (ValueError, OverflowError):
        quality[run_id, "invalid_envelope"] += 1
        return None

    kind = message["device_type"]
    clean, issues = valid_fields(kind, message["data"])
    device = message["device_id"]
    delivery = message["delivery_id"]
    age_ms = row.broker_ms - second * 1000
    if age_ms > late_seconds * 1000:
        issues.add("too_late")
    if age_ms < -2000:
        issues.add("future_timestamp")
    if second < retained_after:
        issues.add("outside_live_state")

    digest = hashlib.sha256(as_json(message["data"]).encode()).hexdigest()
    earlier = db.execute(
        "SELECT delivery_id, payload_hash FROM samples WHERE run_id=? AND device_id=? AND event_second=?",
        (run_id, device, second),
    ).fetchone()
    if earlier:
        issues.add("transport_retry" if earlier[0] == delivery else "duplicate")
        if earlier[1] != digest:
            issues.add("conflicting_payload")
    elif "future_timestamp" not in issues:
        clock = db.execute(
            "SELECT event_second FROM device_clock WHERE run_id=? AND device_id=?", (run_id, device)
        ).fetchone()
        if clock and second < clock[0]:
            issues.add("out_of_order")
        db.execute("""
            INSERT INTO device_clock VALUES (?, ?, ?)
            ON CONFLICT(run_id, device_id) DO UPDATE SET event_second=max(event_second, excluded.event_second)
        """, (run_id, device, second))

    for issue in issues:
        quality[run_id, issue] += 1
    if earlier or issues & {"too_late", "future_timestamp", "outside_live_state"}:
        return None

    db.execute("INSERT INTO samples VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
        run_id, device, message["machine_id"], second, kind, delivery, digest, as_json(clean),
        clean.get("current_a"), clean.get("flow_m3h"),
    ))
    return run_id, second


def calculate_windows(spark, records):
    events = spark.createDataFrame(
        records, "run_id string, pump_id string, event_second long, kind string, current_a double, flow_m3h double"
    )
    current = events.where(F.col("kind") == "motor").select(
        "run_id", "event_second", F.col("pump_id").alias("target_id"), F.lit("current_a").alias("metric"),
        F.col("current_a").alias("value"), F.lit(None).cast("int").alias("reporting_pumps"),
    )
    station = events.groupBy("run_id", "event_second").agg(
        F.count("flow_m3h").alias("reporting_pumps"),
        F.sum("flow_m3h").alias("total"),
    ).select(
        "run_id", "event_second", F.lit(STATION).alias("target_id"), F.lit("station_flow_m3h").alias("metric"),
        F.when(F.col("reporting_pumps") == len(PUMPS), F.col("total")).alias("value"),
        "reporting_pumps",
    )
    points = current.unionByName(station).withColumn("event_time", F.timestamp_seconds("event_second"))

    def windows(minutes):
        return points.groupBy(
            "run_id", "target_id", "metric", F.window("event_time", f"{minutes} minutes")
        ).agg(
            F.avg("value").alias("avg_value"),
            F.max("value").alias("max_value"),
            F.max_by("value", "event_second").alias("latest_value"),
            F.count("value").alias("valid_seconds"),
            F.count("*").alias("observed_seconds"),
            F.max_by("reporting_pumps", "event_second").alias("latest_reporting_pumps"),
        ).select(
            "run_id", "target_id", "metric", F.lit(minutes),
            F.unix_seconds("window.start"), F.unix_seconds("window.end"),
            "avg_value", "max_value", "latest_value", "valid_seconds", "observed_seconds", "latest_reporting_pumps",
        )

    return windows(1).union(windows(10)).collect()


def monitor_batch(db, first, last, limits, quality):
    rows = db.execute("""
        SELECT run_id, pump_id, event_second, device_id, fields
        FROM samples WHERE event_second > ? AND event_second <= ?
        ORDER BY run_id, pump_id, event_second
    """, (first, last))
    for (run_id, pump), frames in groupby(rows, lambda row: row[:2]):
        prior = db.execute("SELECT state FROM monitor_state WHERE run_id=? AND pump=?", (run_id, pump)).fetchone()
        monitor = PumpMonitor(limits, json.loads(prior[0]) if prior else None)
        for second, samples in groupby(frames, lambda row: row[2]):
            inputs = {row[3].split("-")[1]: json.loads(row[4]) for row in samples}
            point, alerts, stuck = monitor.step(second, inputs)
            quality[run_id, "stuck"] += len(stuck)
            db.executemany("""
                INSERT INTO live_alerts VALUES (?, ?, ?, ?, ?)
                ON CONFLICT DO UPDATE SET closed=excluded.closed
            """, ((run_id, pump, code, opened, closed) for code, opened, closed in alerts))
        db.execute("INSERT OR REPLACE INTO monitor_state VALUES (?, ?, ?)",
                   (run_id, pump, as_json(monitor.snapshot())))
        db.execute("INSERT OR REPLACE INTO pump_live VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   (run_id, pump, second, *astuple(point)))


def process_batch(spark, db_path, late_seconds, limits, batch, batch_id):
    records = batch.orderBy("partition", "offset").collect()
    if not records:
        return

    with closing(sqlite3.connect(db_path, timeout=30)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        last_batch, last_broker_ms = db.execute("SELECT batch_id, broker_ms FROM progress").fetchone()
        if batch_id <= last_batch:
            READY.touch()
            return
        broker_ms = max(last_broker_ms, max(row.broker_ms for row in records))
        previously_aligned = last_broker_ms // 1000 - late_seconds
        aligned = broker_ms // 1000 - late_seconds
        retained_after = (previously_aligned // TEN_MINUTES - 1) * TEN_MINUTES
        quality = Counter()
        changed = set()
        offsets = {}

        for row in records:
            offsets[row.partition] = row.offset
            identity = ingest(db, row, late_seconds, retained_after, quality)
            if identity:
                run_id, second = identity
                if second <= aligned:
                    changed.add((run_id, second // TEN_MINUTES * TEN_MINUTES))
        for run_id, second in db.execute(
            "SELECT DISTINCT run_id, event_second FROM samples WHERE event_second > ? AND event_second <= ?",
            (previously_aligned, aligned),
        ):
            changed.add((run_id, second // TEN_MINUTES * TEN_MINUTES))

        points = []
        for run_id, start in sorted(changed):
            points.extend(db.execute("""
                SELECT run_id, pump_id, event_second, kind, current_a, flow_m3h FROM samples
                WHERE run_id = ? AND event_second BETWEEN ? AND ?
            """, (run_id, start, min(start + TEN_MINUTES - 1, aligned))))
        if points:
            output = calculate_windows(spark, points)
            db.executemany("""
                INSERT INTO window_metrics VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, target_id, metric, minutes, window_start) DO UPDATE SET
                    avg_value=excluded.avg_value, max_value=excluded.max_value, latest_value=excluded.latest_value,
                    valid_seconds=excluded.valid_seconds, observed_seconds=excluded.observed_seconds,
                    latest_reporting_pumps=excluded.latest_reporting_pumps
            """, output)
        monitor_batch(db, previously_aligned, aligned, limits, quality)
        db.executemany("""
            INSERT INTO quality_counts VALUES (?, ?, ?)
            ON CONFLICT(run_id, issue) DO UPDATE SET messages=messages + excluded.messages
        """, ((run_id, issue, count) for (run_id, issue), count in quality.items() if count))
        keep_from = (aligned // TEN_MINUTES - 1) * TEN_MINUTES
        db.execute("DELETE FROM samples WHERE event_second < ?", (keep_from,))
        db.execute("DELETE FROM device_clock WHERE event_second < ?", (keep_from,))
        db.executemany("""
            INSERT INTO stream_offsets VALUES (?, ?)
            ON CONFLICT(kafka_partition) DO UPDATE SET kafka_offset=excluded.kafka_offset
        """, offsets.items())
        db.execute("UPDATE progress SET batch_id=?, broker_ms=?", (batch_id, broker_ms))
    READY.touch()
    logging.info("Batch %d: Kafka=%d, ten-minute buckets updated=%d, quality flags=%d",
                 batch_id, len(records), len(changed), sum(quality.values()))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    READY.unlink(missing_ok=True)
    state = Path(os.environ.get("STREAM_STATE_DIR", "/state"))
    db_path = state / "live.db"
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)
    late_seconds = int(os.environ.get("LIVE_LATENESS_SECONDS", "10"))
    if not 1 <= late_seconds <= 60:
        raise ValueError("LIVE_LATENESS_SECONDS must be between 1 and 60")
    limits = DEFAULTS
    if os.environ.get("MYSQL_HOST"):
        from aquaguard.mysql import connect, thresholds
        with connect() as connection:
            limits = thresholds(connection)
    spark = (
        SparkSession.builder.appName("AquaGuard W3")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", KAFKA_TOPIC)
        .option("includeHeaders", "true")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "1000")
        .load()
        .select("partition", "offset", "key", "value", "headers", F.unix_millis("timestamp").alias("broker_ms"))
    )

    def save(batch, batch_id):
        process_batch(spark, db_path, late_seconds, limits, batch, batch_id)

    query = (
        source.writeStream.foreachBatch(save)
        .option("checkpointLocation", str(state / "checkpoint"))
        .trigger(processingTime="5 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
