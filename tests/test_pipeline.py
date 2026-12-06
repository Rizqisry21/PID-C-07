import json
import unittest

from aquaguard import checkpoint, telemetry, verify_w5


class TelemetryContractTests(unittest.TestCase):
    def setUp(self):
        self.record = {
            "schema_version": 1, "run_id": "fixture",
            "event_id": "fixture/P02-MT1/2026-01-01T00:00:00Z",
            "delivery_id": "fixture/P02-MT1/2026-01-01T00:00:00Z/0",
            "device_id": "P02-MT1", "device_type": "motor", "machine_id": "P02",
            "timestamp": "2026-01-01T00:00:00Z",
            "data": {"current_a": 13.5, "motor_temp_c": 61, "status": "RUN", "down_reason": None},
        }
        self.topic = "aquaguard/telemetry/P02/P02-MT1"

    def test_accepts_v1_and_separates_delivery_from_event_identity(self):
        duplicate = {**self.record, "delivery_id": self.record["event_id"] + "/1"}
        for record in (self.record, duplicate):
            decoded = telemetry.decode(json.dumps(record).encode())
            self.assertEqual(telemetry.envelope(decoded, "P02", self.topic), 1767225600)
        self.assertNotEqual(self.record["delivery_id"], duplicate["delivery_id"])

    def test_rejects_invalid_json_and_non_object_payloads(self):
        for payload in (b"{", b"null", b"[]"):
            with self.subTest(payload=payload):
                self.assertIsNone(telemetry.decode(payload))

    def test_rejects_schema_and_routing_mismatches(self):
        cases = {
            "extra field": {**self.record, "extra": True},
            "missing field": {key: value for key, value in self.record.items() if key != "data"},
            "boolean version": {**self.record, "schema_version": True},
            "wrong kind": {**self.record, "device_type": "flow"},
            "fractional timestamp": {**self.record, "timestamp": "2026-01-01T00:00:00.001Z"},
            "non-UTC notation": {**self.record, "timestamp": "2026-01-01T00:00:00+00:00"},
            "bad calendar date": {**self.record, "timestamp": "2026-02-30T00:00:00Z"},
            "foreign event ID": {**self.record, "event_id": "another-event"},
            "foreign delivery ID": {**self.record, "delivery_id": "another-delivery/0"},
        }
        for name, record in cases.items():
            with self.subTest(name=name), self.assertRaises(ValueError):
                telemetry.envelope(record, "P02", self.topic)
        for key, topic in (("P01", self.topic), ("P02", "aquaguard/telemetry/P02/P02-FT1")):
            with self.subTest(key=key, topic=topic), self.assertRaises(ValueError):
                telemetry.envelope(self.record, key, topic)


class QualityAndSignatureTests(unittest.TestCase):
    def test_bad_measurements_leave_valid_fault_evidence(self):
        clean, issues = telemetry.valid_fields("pressure", {"suction_bar": 0.3, "discharge_bar": 80})
        self.assertEqual(clean, {"suction_bar": 0.3})
        self.assertEqual(issues, {"out_of_range"})
        for bad_value, issue in ((None, "missing"), (True, "invalid_type"), ("1.5", "invalid_type"),
                                 (float("nan"), "out_of_range"), (float("inf"), "out_of_range")):
            with self.subTest(value=bad_value, issue=issue):
                self.assertEqual(telemetry.valid_fields("flow", {"flow_m3h": bad_value}), ({}, {issue}))
        self.assertEqual(telemetry.valid_fields("flow", {"flow_m3h": 0}), ({"flow_m3h": 0}, set()))

    def test_invalid_status_does_not_count_as_downtime(self):
        for status, reason in (("run", None), ("DOWN", None), ("RUN", "UNPLANNED")):
            with self.subTest(status=status, reason=reason):
                clean, issues = telemetry.valid_fields("motor", {
                    "current_a": 13.5, "motor_temp_c": 60, "status": status, "down_reason": reason,
                })
                self.assertEqual(clean, {"current_a": 13.5, "motor_temp_c": 60})
                self.assertEqual(issues, {"invalid_status"})

    def test_dry_run_cavitation_stuck_and_alarm_lifecycle(self):
        verify_w5.verify_monitor()

    def test_seeded_simulator_inventory_faults_and_dirty_deliveries(self):
        self.assertEqual(checkpoint.verify_simulator()["devices"], 20)
