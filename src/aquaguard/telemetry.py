import json
from datetime import datetime, timezone
from functools import lru_cache
from math import isfinite
from pathlib import Path

PUMPS = tuple(f"P{number:02}" for number in range(1, 6))
STATION = "ST01"
DEVICES = {"PT1": "pressure", "PT2": "pressure", "FT1": "flow", "MT1": "motor"}
KAFKA_TOPIC = "aquaguard.telemetry.v1"
MQTT_PREFIX = "aquaguard/telemetry"

CONTRACT = json.loads(
    (Path(__file__).resolve().parents[1] / "contracts" / "telemetry-v1.schema.json")
    .read_text(encoding="utf-8")
)
FIELDS = {
    branch["if"]["properties"]["device_type"]["const"]:
    branch["then"]["properties"]["data"]["properties"]
    for branch in CONTRACT["allOf"]
}


def utc_text(second):
    return datetime.fromtimestamp(second, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def event_second(timestamp):
    if not isinstance(timestamp, str) or not timestamp.endswith("Z"):
        raise ValueError("expected UTC timestamp")
    return _utc_second(timestamp)


@lru_cache(maxsize=512)
def _utc_second(timestamp):
    at = datetime.fromisoformat(timestamp[:-1] + "+00:00")
    second = int(at.timestamp())
    if utc_text(second) != timestamp:
        raise ValueError("expected UTC timestamp at whole seconds")
    return second


def decode(payload):
    try:
        record = json.loads(payload)
    except (ValueError, RecursionError):
        return None
    return record if isinstance(record, dict) else None


def envelope(record, key, topic):
    if record is None or set(record) != set(CONTRACT["required"]):
        raise ValueError("invalid message fields")
    pump = record["machine_id"]
    device = record["device_id"]
    kind = record["device_type"]
    run_id = record["run_id"]
    if (
        type(record["schema_version"]) is not int
        or record["schema_version"] != 1
        or not isinstance(run_id, str)
        or not run_id
        or "/" in run_id
        or pump not in PUMPS
        or not isinstance(device, str)
        or not device.startswith(f"{pump}-")
        or not isinstance(kind, str)
        or DEVICES.get(device.split("-", 1)[1]) != kind
        or key != pump
        or topic != f"{MQTT_PREFIX}/{pump}/{device}"
        or not isinstance(record["data"], dict)
    ):
        raise ValueError("invalid schema or device identity")

    second = event_second(record["timestamp"])
    event_id = f"{run_id}/{device}/{record['timestamp']}"
    delivery_id = record["delivery_id"]
    if (
        record["event_id"] != event_id
        or not isinstance(delivery_id, str)
        or not delivery_id.startswith(f"{event_id}/")
        or not delivery_id[len(event_id) + 1:].isdigit()
    ):
        raise ValueError("invalid sample or delivery identity")
    return second


def valid_fields(kind, data):
    fields = FIELDS[kind]
    issues = {"unexpected_field"} if data.keys() - fields.keys() else set()
    clean = {}
    for name, rule in fields.items():
        if name in ("status", "down_reason"):
            continue
        value = data.get(name)
        if value is None:
            issues.add("missing")
        elif type(value) not in (float, int):
            issues.add("invalid_type")
        elif not rule["minimum"] <= value <= rule["maximum"] or not isfinite(value):
            issues.add("out_of_range")
        else:
            clean[name] = value

    if kind == "motor":
        status = data.get("status")
        reason = data.get("down_reason")
        if status is None or "down_reason" not in data:
            issues.add("missing")
        elif status in fields["status"]["enum"] and (
            (status == "DOWN" and reason in ("PLANNED", "UNPLANNED"))
            or (status != "DOWN" and reason is None)
        ):
            clean.update(status=status, down_reason=reason)
        else:
            issues.add("invalid_status")
    return clean, issues
