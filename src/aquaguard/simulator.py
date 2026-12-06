import argparse
import heapq
import json
import logging
import math
import os
import random
import tempfile
import threading
import time
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from aquaguard.telemetry import DEVICES, FIELDS, MQTT_PREFIX, PUMPS, utc_text

DAY = 86400
DIRTY = {"missing": 0.004, "duplicate": 0.004, "spike": 0.004, "late": 0.006}
FAULT_TYPES = ("dry_run", "cavitation", "planned")


@dataclass(frozen=True)
class Fault:
    pump: str
    kind: str
    start: int
    duration: int
    downtime: int = 0


@dataclass(frozen=True)
class Delivery:
    second: int
    record: dict
    injection: str | None = None


def schedule(name, filename):
    if filename:
        faults = [Fault(**item) for item in json.loads(Path(filename).read_text(encoding="utf-8"))]
    elif name == "demo":
        faults = [Fault("P02", "dry_run", 90, 120, 45),
                  Fault("P04", "cavitation", 100, 150, 45),
                  Fault("P05", "planned", 150, 60)]
    elif name == "history":
        faults = [Fault("P02", "dry_run", DAY + 8 * 3600, 240, 3600),
                  Fault("P04", "cavitation", 3 * DAY + 10 * 3600, 900, 7200),
                  Fault("P05", "planned", 5 * DAY + 6 * 3600, 1800)]
    else:
        faults = []
    by_pump = {pump: [] for pump in PUMPS}
    for fault in sorted(faults, key=lambda item: item.start):
        if (
            fault.pump not in by_pump
            or fault.kind not in FAULT_TYPES
            or fault.start < 0
            or fault.duration <= 0
            or fault.downtime < 0
            or (fault.kind == "planned" and fault.downtime != 0)
        ):
            raise ValueError(f"invalid fault: {fault}")
        earlier = by_pump[fault.pump]
        if earlier and fault.start < earlier[-1].start + earlier[-1].duration + earlier[-1].downtime:
            raise ValueError(f"overlapping faults for {fault.pump}")
        earlier.append(fault)
    return by_pump


class Simulation:
    def __init__(self, seed, faults, rates, stuck_rate=0):
        self.seed = seed
        self.signal = random.Random(seed)
        self.dirty = random.Random(seed + 1)
        self.loads = [0.5] * len(PUMPS)
        self.temperatures = [54.0] * len(PUMPS)
        self.faults = faults
        self.rates = rates
        self.stuck_rate = stuck_rate
        self.stuck_random = random.Random(seed + 2)
        self.holds = {}

    def readings(self, index, second, elapsed):
        pump = PUMPS[index]
        phase = math.tau * (second % DAY) / DAY
        demand = 0.55 + 0.20 * math.sin(phase - 1.4) + 0.07 * math.sin(math.tau * elapsed / 95)
        target = demand + 0.08 * math.sin(elapsed / 34 + index) + self.signal.gauss(0, 0.012)
        load = self.loads[index] = min(0.95, max(0.12, 0.82 * self.loads[index] + 0.18 * target))
        flow = 65 + 220 * load + self.signal.gauss(0, 1.4)
        current = 23 + 35 * load + self.signal.gauss(0, 0.4)
        suction = 1.78 - 1.17 * load
        discharge = 3.05 + 2.8 * load
        target_temp = 38 + 35 * load
        status, reason = "RUN", None

        for fault in self.faults[pump]:
            age = elapsed - fault.start
            if not 0 <= age < fault.duration + fault.downtime:
                continue
            if fault.kind == "planned" or age >= fault.duration:
                status, reason = "DOWN", "PLANNED" if fault.kind == "planned" else "UNPLANNED"
                flow, current, suction, discharge, target_temp = 0, 0, 1.7, 1.85, 33
            elif fault.kind == "dry_run":
                flow = max(0.1, 1.6 + self.signal.gauss(0, 0.3))
                current = 13.5 + self.signal.gauss(0, 0.35)
                suction, discharge, target_temp = 0.2, 0.48, 84
            else:
                flow = 0.8 * flow + 35 * math.sin(math.tau * age / 9)
                current += 2.1 * math.sin(math.tau * age / 9)
                suction, target_temp = 0.32 + 0.03 * math.sin(age), target_temp + 7
            break

        self.temperatures[index] += (target_temp - self.temperatures[index]) / 180
        return {
            **{
                f"PT{channel}": {
                    "suction_bar": round(suction + self.signal.gauss(0, 0.012), 3),
                    "discharge_bar": round(discharge + self.signal.gauss(0, 0.018), 3),
                }
                for channel in (1, 2)
            },
            "FT1": {"flow_m3h": round(flow, 3)},
            "MT1": {
                "current_a": round(current, 3),
                "motor_temp_c": round(self.temperatures[index], 3),
                "status": status,
                "down_reason": reason,
            },
        }

    def inject(self, second, record):
        draw = self.dirty.random()
        for issue, rate in self.rates.items():
            if draw >= rate:
                draw -= rate
                continue
            if issue == "duplicate":
                return [
                    Delivery(second, record),
                    Delivery(second, {**record, "delivery_id": record["event_id"] + "/1"}, issue),
                ]
            if issue == "late":
                delay = self.dirty.choice((4, 15))
                return [Delivery(second + delay, record, issue)]
            data = record["data"]
            numeric = [name for name, rule in FIELDS[record["device_type"]].items()
                       if rule.get("type") == "number"]
            field = self.dirty.choice(numeric)
            data[field] = None if issue == "missing" else FIELDS[record["device_type"]][field]["maximum"] * 2
            return [Delivery(second, record, issue)]
        return [Delivery(second, record)]

    def ticks(self, start, run_id, seconds=None):
        pending = []
        ordinal = 0
        elapsed = 0
        while seconds is None or elapsed < seconds or pending:
            second = start + elapsed
            if seconds is None or elapsed < seconds:
                stamp = utc_text(second)
                for index, pump in enumerate(PUMPS):
                    readings = self.readings(index, second, elapsed)
                    for suffix, data in readings.items():
                        device = f"{pump}-{suffix}"
                        event_id = f"{run_id}/{device}/{stamp}"
                        record = {
                            "schema_version": 1, "run_id": run_id, "event_id": event_id,
                            "delivery_id": event_id + "/0", "device_id": device,
                            "device_type": DEVICES[suffix], "machine_id": pump,
                            "timestamp": stamp, "data": data,
                        }
                        stuck = False
                        if suffix == "PT2" and self.stuck_rate:
                            if readings["MT1"]["status"] == "RUN" and data["suction_bar"] >= 0.5:
                                until, held = self.holds.get(pump, (0, None))
                                if second >= until and self.stuck_random.random() < self.stuck_rate:
                                    until, held = second + 45, data["suction_bar"]
                                    self.holds[pump] = (until, held)
                                if second < until:
                                    data["suction_bar"] = held
                                    stuck = True
                            else:
                                self.holds.pop(pump, None)
                        sends = [Delivery(second, record, "stuck")] if stuck else self.inject(second, record)
                        for delivery in sends:
                            heapq.heappush(pending, (delivery.second, ordinal, delivery))
                            ordinal += 1
            deliveries = []
            while pending and pending[0][0] <= second:
                deliveries.append(heapq.heappop(pending)[2])
            yield elapsed, deliveries
            elapsed += 1


def payload(record):
    return json.dumps(record, separators=(",", ":"), allow_nan=False).encode()


def record_injection(manifest, delivery):
    if delivery.injection:
        manifest.write(json.dumps({
            "type": delivery.injection,
            "delivery_id": delivery.record["delivery_id"],
            "received_at": utc_text(delivery.second),
        }, separators=(",", ":")) + "\n")


def live(sim, start, run_id, seconds, manifest):
    import paho.mqtt.client as mqtt

    connected = threading.Event()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"aquaguard-sim-{run_id}")

    def on_connect(_client, _userdata, _flags, reason, _properties):
        if not reason.is_failure:
            connected.set()

    client.on_connect = on_connect
    client.connect(os.environ.get("MQTT_HOST", "mqtt"), 1883)
    client.loop_start()
    try:
        if not connected.wait(10):
            raise TimeoutError("MQTT connection was not accepted")
        for elapsed, deliveries in sim.ticks(start, run_id, seconds):
            # Keep tick scheduling aligned with the UTC clock used by event timestamps.
            time.sleep(max(0, start + elapsed - time.time()))
            publications = []
            for delivery in deliveries:
                record = delivery.record
                topic = f"{MQTT_PREFIX}/{record['machine_id']}/{record['device_id']}"
                publications.append((client.publish(topic, payload(record), qos=1), delivery))
            for publication, delivery in publications:
                publication.wait_for_publish(timeout=5)
                if not publication.is_published():
                    raise TimeoutError("MQTT publish was not acknowledged")
                record_injection(manifest, delivery)
            Path("/tmp/simulator.ready").touch()
    finally:
        client.disconnect()
        client.loop_stop()


def backfill(sim, start, run_id, seconds, manifest):
    from bson import Binary
    from pymongo import ReturnDocument, UpdateOne

    from aquaguard.archive import archive

    with archive() as (client, collection):
        client.admin.command("ping")
        config = {
            "start": start, "seconds": seconds, "seed": sim.seed, "rates": sim.rates,
            "faults": [asdict(fault) for faults in sim.faults.values() for fault in faults],
        }
        prior = collection.database["backfill_runs"].find_one_and_update(
            {"_id": run_id}, {"$setOnInsert": {"config": config}},
            upsert=True, return_document=ReturnDocument.AFTER,
        )
        if prior["config"] != config:
            raise ValueError("backfill run ID already belongs to a different configuration")
        updates = []
        injected = []
        count = 0

        def flush():
            if updates:
                collection.bulk_write(updates, ordered=False)
                for delivery in injected:
                    record_injection(manifest, delivery)
                updates.clear()
                injected.clear()

        for _, deliveries in sim.ticks(start, run_id, seconds):
            for delivery in deliveries:
                record = delivery.record
                document = {
                    "source": "backfill", "payload": Binary(payload(record)),
                    "received_at": datetime.fromtimestamp(delivery.second, timezone.utc),
                    "event_time": datetime.fromisoformat(record["timestamp"][:-1] + "+00:00"),
                    "run_id": run_id,
                    "mqtt_topic": f"{MQTT_PREFIX}/{record['machine_id']}/{record['device_id']}",
                }
                updates.append(UpdateOne(
                    {"_id": f"backfill:{record['delivery_id']}"}, {"$setOnInsert": document}, upsert=True,
                ))
                if delivery.injection:
                    injected.append(delivery)
                count += 1
                if len(updates) >= 2000:
                    flush()
        flush()
        logging.info("Backfill finished: run=%s, deliveries=%d", run_id, count)


def main():
    parser = argparse.ArgumentParser(description="Generate AquaGuard pump telemetry")
    parser.add_argument("mode", choices=("live", "backfill"), nargs="?", default="live")
    parser.add_argument("--seed", type=int, default=int(os.environ.get("SIM_SEED", "42")))
    parser.add_argument("--scenario", choices=("normal", "demo", "history"), default=os.environ.get("SIM_SCENARIO") or None)
    parser.add_argument("--schedule", default=os.environ.get("SIM_SCHEDULE") or None, help="JSON list of fault episodes")
    parser.add_argument("--start", type=date.fromisoformat, help="First UTC date for backfill")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--seconds", type=int, help="Override duration for a bounded run")
    parser.add_argument("--run-id", default=os.environ.get("SIM_RUN_ID") or None)
    parser.add_argument("--stuck-rate", type=float, default=float(os.environ.get("SIM_STUCK_RATE", "0")))
    parser.add_argument("--packed", action="store_true", help="Store the historical raw archive in compressed hour chunks")
    parser.add_argument("--manifest-dir", type=Path, default=Path("/sim-data"))
    for issue, default in DIRTY.items():
        parser.add_argument(f"--{issue}-rate", type=float,
                            default=float(os.environ.get(f"SIM_{issue.upper()}_RATE", default)))
    args = parser.parse_args()
    rates = {issue: getattr(args, f"{issue}_rate") for issue in DIRTY}
    if any(not 0 <= rate <= 1 for rate in (*rates.values(), args.stuck_rate)) or sum(rates.values()) > 1:
        parser.error("injection rates must be in [0,1] and add up to at most 1")
    if args.days <= 0 or (args.seconds is not None and args.seconds <= 0):
        parser.error("duration must be positive")
    if args.mode == "live" and (args.start or args.packed):
        parser.error("--start and --packed are only supported for backfill")

    if args.mode == "live":
        start = math.ceil(time.time())
        seconds = args.seconds
        scenario = args.scenario or "demo"
    else:
        last_date = datetime.now(timezone.utc).date()
        first = args.start or last_date - timedelta(days=args.days)
        start = int(datetime(first.year, first.month, first.day, tzinfo=timezone.utc).timestamp())
        seconds = args.seconds or args.days * DAY
        if start + seconds > int(time.time()) // DAY * DAY:
            parser.error("backfill must finish before today UTC")
        scenario = args.scenario or "history"

    run_id = args.run_id or f"{args.mode}-{start}-{args.seed}"
    if not run_id or any(not (char.isascii() and (char.isalnum() or char in "-_")) for char in run_id):
        parser.error("run ID must contain only ASCII letters, digits, hyphens, and underscores")
    sim = Simulation(args.seed, schedule(scenario, args.schedule), rates, args.stuck_rate)
    args.manifest_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.info("Simulator start: run=%s, scenario=%s", run_id, scenario)
    manifest_path = args.manifest_dir / f"{run_id}.ndjson"
    if args.mode == "live":
        with manifest_path.open("w", encoding="utf-8", buffering=1) as manifest:
            live(sim, start, run_id, seconds, manifest)
    else:
        with tempfile.TemporaryDirectory(dir=args.manifest_dir) as directory:
            pending = Path(directory) / manifest_path.name
            with pending.open("w", encoding="utf-8") as manifest:
                if args.packed:
                    from aquaguard.packed import write_backfill
                    written = write_backfill(sim, start, run_id, seconds, manifest,
                                             restore_manifest=not manifest_path.exists())
                else:
                    backfill(sim, start, run_id, seconds, manifest)
                    written = True
            if written:
                pending.replace(manifest_path)


if __name__ == "__main__":
    main()
