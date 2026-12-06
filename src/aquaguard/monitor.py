from collections import deque
from dataclasses import dataclass
from statistics import median, pstdev

DEFAULTS = {
    "dry_flow": 5.0, "dry_current_ratio": 0.60,
    "healthy_flow": 50.0, "healthy_suction": 0.50,
    "cav_suction": 0.45, "cav_flow_sd": 15.0,
    "critical_temp": 85.0, "critical_discharge": 7.0,
    "stuck_peer_span": 0.02,
}
RULES = {"DRY_RUN": 3, "CAVITATION": 1, "HIGH_TEMP": 3, "HIGH_DISCHARGE": 3}


@dataclass
class Point:
    current: float | None
    flow: float | None
    suction: float | None
    discharge: float | None
    temperature: float | None
    status: str | None
    reason: str | None


class PumpMonitor:
    def __init__(self, limits, state=None):
        state = state or {}
        self.limits = limits
        self.last = state.get("last")
        self.healthy = deque(state.get("healthy", ()))
        self.cav = deque(state.get("cav", ()))
        self.low = sum(row[2] for row in self.cav)
        self.pressure = state.get("pressure", {})
        self.rules = state.get("rules", {rule: [0, None, 0] for rule in RULES})
        self.dry_limit = state.get("dry_limit")

    def snapshot(self):
        return {
            "last": self.last, "healthy": list(self.healthy), "cav": list(self.cav),
            "pressure": self.pressure, "rules": self.rules, "dry_limit": self.dry_limit,
        }

    def clean_pressure(self, second, inputs, running):
        left = inputs.get("PT1", {})
        right = inputs.get("PT2", {})
        stuck = set()
        suction = []
        for name, channel, peer in (("PT1", left, right), ("PT2", right, left)):
            value, other = channel.get("suction_bar"), peer.get("suction_bar")
            earlier = self.pressure.get(name)
            if not running or value is None:
                self.pressure.pop(name, None)
            elif earlier and earlier[0] == value:
                if other is not None:
                    earlier[2] = other if earlier[2] is None else min(earlier[2], other)
                    earlier[3] = other if earlier[3] is None else max(earlier[3], other)
                if (second - earlier[1] >= 29 and earlier[2] is not None
                        and earlier[3] - earlier[2] >= self.limits["stuck_peer_span"]):
                    stuck.add(name)
            else:
                self.pressure[name] = [value, second, other, other]
            if value is not None and name not in stuck:
                suction.append(value)
        discharge = [item["discharge_bar"] for item in (left, right) if "discharge_bar" in item]
        return (sum(suction) / len(suction) if suction else None,
                sum(discharge) / len(discharge) if discharge else None, stuck)

    def step(self, second, inputs):
        if self.last is not None and second <= self.last:
            raise ValueError("monitor requires ascending event seconds")
        if self.last is not None and second != self.last + 1:
            self.pressure.clear()
            for rule in self.rules.values():
                rule[0] = rule[2] = 0
            if self.rules["DRY_RUN"][1] is None:
                self.dry_limit = None
        self.last = second
        motor = inputs.get("MT1", {})
        flow = inputs.get("FT1", {}).get("flow_m3h")
        current, status, temp = motor.get("current_a"), motor.get("status"), motor.get("motor_temp_c")
        suction, discharge, stuck = self.clean_pressure(second, inputs, status == "RUN")
        p = Point(current, flow, suction, discharge, temp, status, motor.get("down_reason"))
        limits = self.limits

        while self.healthy and self.healthy[0][0] < second - 60:
            self.healthy.popleft()
        while self.cav and self.cav[0][0] <= second - 60:
            self.low -= self.cav.popleft()[2]

        dry, cavitation = None, None
        if status == "RUN":
            if flow is not None and current is not None:
                if flow > limits["dry_flow"]:
                    dry = False
                else:
                    if self.dry_limit is None and len(self.healthy) >= 20:
                        self.dry_limit = limits["dry_current_ratio"] * median(value for _, value in self.healthy)
                    if self.dry_limit is not None:
                        dry = current <= self.dry_limit
                if flow >= limits["healthy_flow"] and suction is not None and suction >= limits["healthy_suction"]:
                    self.healthy.append((second, current))
            if flow is not None and suction is not None:
                low = suction < limits["cav_suction"]
                self.cav.append((second, flow, low))
                self.low += low
                cavitation = self.low >= 45 and pstdev(
                    value for _, value, low_pressure in self.cav if low_pressure
                ) >= limits["cav_flow_sd"]
        elif status is not None:
            dry = cavitation = False

        verdicts = {
            "DRY_RUN": dry, "CAVITATION": cavitation,
            "HIGH_TEMP": None if temp is None else temp >= limits["critical_temp"],
            "HIGH_DISCHARGE": None if discharge is None else discharge >= limits["critical_discharge"],
        }
        alerts = []
        for code, verdict in verdicts.items():
            streak, opened, clear = self.rules[code]
            if opened is None:
                streak = streak + 1 if verdict else 0
                if streak >= RULES[code]:
                    opened = second
                    alerts.append((code, opened, None))
            else:
                clear = clear + 1 if verdict is False else 0
                if clear == 10:
                    alerts.append((code, opened, second))
                    streak, opened, clear = 0, None, 0
            self.rules[code] = [streak, opened, clear]
        if self.rules["DRY_RUN"][:2] == [0, None]:
            self.dry_limit = None
        return p, alerts, stuck
