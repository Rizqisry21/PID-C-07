import argparse
import json
import math
import os
import sqlite3
import time
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from statistics import correlation, mean, pstdev

from aquaguard.simulator import DIRTY, Simulation, schedule
from aquaguard.telemetry import DEVICES, KAFKA_TOPIC, MQTT_PREFIX, PUMPS, STATION, event_second, valid_fields


def utc(second):
    return datetime.fromtimestamp(second, timezone.utc)


def verify_simulator():
    zero = dict.fromkeys(DIRTY, 0)
    start = event_second("2026-01-01T07:00:00Z")

    def generate(scenario, rates=zero, seconds=300):
        sim = Simulation(42, schedule(scenario, None), rates)
        return [(tick, delivery) for tick, batch in sim.ticks(start, "verify", seconds) for delivery in batch]

    normal = generate("normal")
    assert normal == generate("normal"), "seed was not reproducible"
    assert len(normal) == 300 * 20
    by_device = {f"{pump}-{suffix}" for pump in PUMPS for suffix in DEVICES}
    assert {event.record["device_id"] for _, event in normal} == by_device
    clean = {
        (tick, event.record["device_id"]): event.record["data"] for tick, event in normal
    }
    feed = [clean[tick, "P01-FT1"]["flow_m3h"] for tick in range(300)]
    load = [clean[tick, "P01-MT1"]["current_a"] for tick in range(300)]
    pressure = [clean[tick, "P01-PT1"]["suction_bar"] for tick in range(300)]
    assert correlation(feed, load) > 0.9 and correlation(feed, pressure) < -0.9
    assert any(clean[tick, "P01-PT1"] != clean[tick, "P01-PT2"] for tick in range(300))

    demo = generate("demo")
    faults = {(tick, event.record["device_id"]): event.record["data"] for tick, event in demo}
    for _, event in demo:
        assert not valid_fields(event.record["device_type"], event.record["data"])[1], event.record
    assert faults[90, "P02-FT1"]["flow_m3h"] <= 5
    dry_current = faults[90, "P02-MT1"]["current_a"]
    healthy_current = mean(faults[tick, "P02-MT1"]["current_a"] for tick in range(30, 90))
    assert dry_current <= 0.6 * healthy_current and faults[90, "P02-MT1"]["status"] == "RUN"
    assert faults[210, "P02-MT1"]["down_reason"] == "UNPLANNED"
    assert all(faults[tick, "P04-PT1"]["suction_bar"] < 0.45 for tick in range(100, 160))
    assert pstdev(faults[tick, "P04-FT1"]["flow_m3h"] for tick in range(100, 160)) >= 15
    assert faults[250, "P04-MT1"]["down_reason"] == "UNPLANNED"
    assert faults[150, "P05-MT1"]["down_reason"] == "PLANNED"

    for issue, quality_code in (("missing", "missing"), ("spike", "out_of_range")):
        dirty = generate("normal", {**zero, issue: 1}, seconds=1)
        assert len(dirty) == 20
        for _, event in dirty:
            assert event.injection == issue
            assert quality_code in valid_fields(event.record["device_type"], event.record["data"])[1]
    duplicate = generate("normal", {**zero, "duplicate": 1}, seconds=1)
    assert len({event.record["event_id"] for _, event in duplicate}) == 20
    assert len({event.record["delivery_id"] for _, event in duplicate}) == 40
    delayed = generate("normal", {**zero, "late": 1}, seconds=1)
    assert {tick for tick, _ in delayed} == {4, 15}
    return {"devices": len(by_device), "flow_current_correlation": round(correlation(feed, load), 3),
            "flow_suction_correlation": round(correlation(feed, pressure), 3), "faults": ["dry_run", "cavitation", "planned"]}


def raw_between(collection, run_id, start, end, offsets):
    criteria = {
        "source": "live", "run_id": run_id, "event_time": {"$gte": utc(start), "$lt": utc(end)},
        "$or": [{"kafka_partition": part, "kafka_offset": {"$lte": offset}} for part, offset in offsets.items()],
    }
    return list(collection.find(criteria).sort([("kafka_partition", 1), ("kafka_offset", 1)]))


def wait_for_archive(collection, offsets):
    assert offsets, "Spark has not committed Kafka offsets yet"
    keys = [f"{KAFKA_TOPIC}:{part}:{offset}" for part, offset in offsets.items()]
    deadline = time.monotonic() + 20
    while collection.count_documents({"_id": {"$in": keys}}) != len(keys):
        assert time.monotonic() < deadline, "Mongo raw writer has not reached the Spark snapshot offsets"
        time.sleep(0.2)


def prepare_points(docs, late_seconds):
    canonical = {}
    for doc in docs:
        age = (doc["received_at"] - doc["event_time"]).total_seconds()
        if -2 <= age <= late_seconds:
            record = json.loads(doc["payload"])
            second = event_second(record["timestamp"])
            canonical.setdefault((second, record["device_id"]), record)

    points = {pump: {} for pump in PUMPS}
    seconds = {}
    for (second, _), record in canonical.items():
        flow_by_pump = seconds.setdefault(second, {})
        data = record["data"]
        pump = record["machine_id"]
        if record["device_type"] == "motor":
            current = data.get("current_a")
            points[pump][second] = current if type(current) in (int, float) and 0 <= current <= 100 else None
        elif record["device_type"] == "flow":
            flow = data.get("flow_m3h")
            if type(flow) in (int, float) and 0 <= flow <= 350:
                flow_by_pump[pump] = flow
    points[STATION] = {
        second: sum(flows.values()) if len(flows) == len(PUMPS) else None
        for second, flows in seconds.items()
    }
    counts = {second: len(flows) for second, flows in seconds.items()}
    return points, counts


def verify_kafka(docs):
    from confluent_kafka import Consumer, TopicPartition

    sample = {}
    for doc in docs:
        record = json.loads(doc["payload"])
        sample.setdefault(record["device_id"], doc)
    assert len(sample) == 20
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "group.id": "aquaguard-checkpoint-read", "enable.auto.commit": False,
    })
    try:
        for doc in sample.values():
            consumer.assign([TopicPartition(KAFKA_TOPIC, doc["kafka_partition"], doc["kafka_offset"])])
            record = consumer.poll(10)
            assert record is not None and record.error() is None, record
            assert record.offset() == doc["kafka_offset"] and record.partition() == doc["kafka_partition"]
            assert record.value() == bytes(doc["payload"]) and record.key() == bytes(doc["kafka_key"])
            payload = json.loads(record.value())
            topic = f"{MQTT_PREFIX}/{payload['machine_id']}/{payload['device_id']}"
            assert dict(record.headers())["mqtt_topic"] == topic.encode() and doc["mqtt_topic"] == topic
    finally:
        consumer.close()
    return len(sample)


def compare(rows, points, counts, minutes):
    assert {row["target_id"] for row in rows} == set(PUMPS) | {STATION}, "missing window output targets"
    for row in rows:
        target = row["target_id"]
        values = points[target]
        start, end = row["window_start"], row["window_end"]
        assert end - start == minutes * 60 and start % (minutes * 60) == 0
        assert row["metric"] == ("station_flow_m3h" if target == STATION else "current_a")
        valid = [value for value in values.values() if value is not None]
        assert valid, f"no valid samples in window for {target}"
        latest = max(values)
        expected = (mean(valid), max(valid), values[latest])
        actual = (row["avg_value"], row["max_value"], row["latest_value"])
        for found, wanted in zip(actual, expected):
            equal = found is None if wanted is None else found is not None and math.isclose(found, wanted, rel_tol=1e-8)
            assert equal, (target, actual, expected)
        assert row["valid_seconds"] == len(valid) and row["observed_seconds"] == len(values), (target, dict(row))
        if target == STATION:
            assert row["latest_reporting_pumps"] == counts[latest]


def verify_live(collection, run_id, full_ten_minute):
    selector = {"source": "live", "event_time": {"$exists": True}}
    if run_id:
        selector["run_id"] = run_id
    latest = collection.find_one(selector, sort=[("event_time", -1)])
    assert latest, "no live raw data archived"
    run_id = latest["run_id"]
    first = collection.find_one({**selector, "run_id": run_id}, sort=[("event_time", 1)])
    start = int(first["event_time"].replace(tzinfo=timezone.utc).timestamp())
    late_seconds = int(os.environ.get("LIVE_LATENESS_SECONDS", "10"))

    with closing(sqlite3.connect("file:/state/live.db?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        progress = db.execute("SELECT batch_id,broker_ms FROM progress").fetchone()
        offsets = dict(db.execute("SELECT kafka_partition,kafka_offset FROM stream_offsets"))
        cutoff = progress["broker_ms"] // 1000 - late_seconds
        minute_start = ((cutoff - 16) // 60 - 1) * 60
        minute_end = minute_start + 60
        assert minute_start >= start, "wait for the first full event minute and late deliveries"
        if full_ten_minute:
            ten_start = (cutoff // 600 - 1) * 600
            assert ten_start >= start, "wait for a full ten-minute event window"
        else:
            upper = cutoff // 600 * 600
            ten_start = upper if cutoff - upper >= 60 else upper - 600
        windows = {}
        for minutes, window_start in ((1, minute_start), (10, ten_start)):
            windows[minutes] = list(db.execute("""
                SELECT * FROM window_metrics WHERE run_id=? AND minutes=? AND window_start=?
            """, (run_id, minutes, window_start)))
        quality = dict(db.execute("SELECT issue,messages FROM quality_counts WHERE run_id=?", (run_id,)))

    wait_for_archive(collection, offsets)
    minute_docs = raw_between(collection, run_id, minute_start, minute_end, offsets)
    devices = {}
    for doc in minute_docs:
        record = json.loads(doc["payload"])
        devices.setdefault(record["device_id"], set()).add(record["event_id"])
    rates = [len(values) for values in devices.values()]
    assert set(devices) == {f"{pump}-{device}" for pump in PUMPS for device in DEVICES}
    assert min(rates) >= 57 and max(rates) <= 60, rates
    kafka_matches = verify_kafka(minute_docs)
    minute_points, minute_counts = prepare_points(minute_docs, late_seconds)
    compare(windows[1], minute_points, minute_counts, 1)

    ten_end = min(ten_start + 600, cutoff + 1)
    ten_docs = raw_between(collection, run_id, ten_start, ten_end, offsets)
    ten_points, ten_counts = prepare_points(ten_docs, late_seconds)
    compare(windows[10], ten_points, ten_counts, 10)
    for issue in ("missing", "duplicate", "out_of_range", "out_of_order", "too_late"):
        assert quality.get(issue, 0) > 0, f"no live evidence yet for {issue}"
    return {
        "run_id": run_id, "batch_id": progress["batch_id"], "verified_minute_utc": utc(minute_start).isoformat(),
        "min_samples_per_device": min(rates), "max_samples_per_device": max(rates),
        "mongo_messages_in_minute": len(minute_docs), "kafka_payload_matches": kafka_matches,
        "spark_targets_per_window": 6, "ten_minute_window_observed_seconds": len(ten_counts),
        "quality_counts": quality,
    }


def verify_backfill(collection, run_id):
    docs = list(collection.find({"source": "backfill", "run_id": run_id}))
    records = [json.loads(doc["payload"]) for doc in docs]
    assert len({record["device_id"] for record in records}) == 20
    assert len({record["event_id"] for record in records}) == 300 * 20
    assert len({record["delivery_id"] for record in records}) == len(docs)
    trips = Counter(
        record["machine_id"] for record in records
        if record["device_type"] == "motor" and record["data"]["down_reason"] == "UNPLANNED"
    )
    assert set(trips) == {"P02", "P04"}
    return {"run_id": run_id, "documents": len(docs), "unplanned_motor_deliveries_by_pump": dict(trips)}


def main():
    parser = argparse.ArgumentParser(description="Verify live W3 results against Kafka and MongoDB")
    parser.add_argument("--run-id")
    parser.add_argument("--full-ten-minute", action="store_true")
    parser.add_argument("--simulator-only", action="store_true")
    parser.add_argument("--backfill-run")
    args = parser.parse_args()
    result = {"model": verify_simulator()}
    if not args.simulator_only:
        from aquaguard.archive import archive

        with archive() as (_, collection):
            result["live"] = verify_live(collection, args.run_id, args.full_ten_minute)
            if args.backfill_run:
                result["backfill"] = verify_backfill(collection, args.backfill_run)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
