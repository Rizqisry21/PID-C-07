"use strict";

const el = id => document.getElementById(id);
const pages = {
  overview: "Station overview", pumps: "Pump monitoring", alerts: "Alerts & events",
  history: "Historical analysis", quality: "Data quality"
};
const nodeLinks = [...document.querySelectorAll("nav [data-view]")];
const pumps = el("main").dataset.pumps.split(",");
const station = el("main").dataset.station;
const alarmNames = {
  DRY_RUN: "Dry-run", CAVITATION: "Cavitation", HIGH_TEMP: "High temperature",
  HIGH_DISCHARGE: "High discharge"
};
const telemetry = {data: null, error: false, pending: false, received: 0};
const warehouse = {data: null, error: false, pending: false, sequence: 0};
const palette = ["#147d6c", "#986132", "#516aa2", "#974d73", "#5d753d"];
const modes = {
  flow: {metric: "station_flow_m3h", unit: "m³/h", label: "Station flow"},
  current: {metric: "current_a", unit: "A", label: "Motor current"}
};
const motorStates = [
  ["RUN", "Running", "--running"], ["DOWN", "Down", "--down"],
  ["IDLE", "Idle", "--idle"], ["UNKNOWN", "Unknown", "--unknown"]
];
const plots = new Map();
let page = "overview";
let overviewMode = "flow";

function node(tag, text, className) {
  const item = document.createElement(tag);
  if (text != null) item.textContent = text;
  if (className) item.className = className;
  return item;
}
function set(id, value) {
  if (el(id).textContent !== value) el(id).textContent = value;
}
function number(value, digits = 0) {
  return value == null ? "—" : Number(value).toLocaleString("en", {
    maximumFractionDigits: digits, minimumFractionDigits: digits
  });
}
function utc(second) {
  return second == null ? "—" : new Date(second * 1000).toISOString().slice(0, 19).replace("T", " ");
}
function dateLabel(day) {
  return new Intl.DateTimeFormat("en-GB", {day: "numeric", month: "short", year: "numeric", timeZone: "UTC"})
    .format(new Date(day + "T00:00:00Z"));
}
function textIssue(issue) {
  return issue === "too_late_live" ? "Past live cutoff" : issue.replaceAll("_", " ").replace(/^./, char => char.toUpperCase());
}
function table(id, rows, empty) {
  const target = el(id);
  const columns = [...target.closest("table").tHead.rows[0].cells];
  const focused = target.contains(document.activeElement) ? document.activeElement.dataset.pump : null;
  if (!rows.length) {
    const cell = node("td", empty, "empty");
    cell.colSpan = columns.length;
    const row = node("tr");
    row.append(cell);
    target.replaceChildren(row);
    return;
  }
  target.replaceChildren(...rows.map(values => {
    const row = node("tr");
    for (const [index, value] of values.entries()) {
      const cell = node("td");
      cell.classList.toggle("numeric", columns[index].classList.contains("numeric"));
      cell.append(value instanceof Node ? value : String(value));
      row.append(cell);
    }
    return row;
  }));
  if (focused) {
    const next = [...target.querySelectorAll("[data-pump]")].find(link => link.dataset.pump === focused);
    next?.focus({preventScroll: true});
  }
}
function tag(name, tone) {
  const item = node("span", name, "status-tag");
  item.dataset.tone = tone;
  return item;
}
function asset(pump) {
  const link = node("a", pump, "asset-link");
  link.href = "#pumps";
  link.dataset.pump = pump;
  link.addEventListener("click", () => {
    el("trend-pump").value = pump;
    if (page === "pumps") renderPumpTrend();
  });
  return link;
}
function foreground(canvas) {
  const size = canvas.getBoundingClientRect();
  const w = Math.round(size.width), h = Math.round(size.height);
  if (w < 50 || h < 40) return null;
  const scale = Math.min(devicePixelRatio, 2);
  canvas.width = Math.round(w * scale);
  canvas.height = Math.round(h * scale);
  const ctx = canvas.getContext("2d");
  ctx.setTransform(scale, 0, 0, scale, 0, 0);
  return {ctx, w, h};
}
function legend(id, traces, note = "") {
  const items = traces.map(trace => {
    const item = node("span");
    const marker = node("i", null, "swatch");
    marker.style.setProperty("--swatch", trace.color);
    marker.setAttribute("aria-hidden", "true");
    item.append(marker, trace.label);
    return item;
  });
  if (note) items.push(node("span", note, "window-note"));
  el(id).replaceChildren(...items);
}
function chart(id, labels, traces, {unit, fixed, source = telemetry, details = [], partial = []}) {
  const canvas = el(id);
  const plot = canvas.parentElement;
  let tip = plot.querySelector(".chart-tooltip");
  let cursor = plot.querySelector(".chart-cursor");
  if (!tip) {
    tip = node("output", null, "chart-tooltip");
    cursor = node("span", null, "chart-cursor");
    cursor.setAttribute("aria-hidden", "true");
    tip.hidden = cursor.hidden = true;
    plot.append(cursor, tip);
    canvas.setAttribute("aria-describedby", "chart-keyboard");
  }
  canvas.tabIndex = labels.length ? 0 : -1;
  const hide = () => { tip.hidden = cursor.hidden = true; };
  if (!labels.length) hide();
  const draw = () => {
    const view = foreground(canvas);
    if (!view) return;
    const {ctx, w, h} = view;
    ctx.font = '11px "DM Sans", sans-serif';
    ctx.fillStyle = "#626c67";
    const values = traces.flatMap(trace => trace.values.filter(value => value != null));
    if (!values.length) {
      hide();
      canvas.tabIndex = -1;
      canvas.onpointermove = canvas.onpointerdown = canvas.onfocus = canvas.onkeydown = null;
      ctx.textAlign = "center";
      ctx.fillText(blank(source, "No readings available"), w / 2, h / 2);
      return;
    }
    const top = 9, right = w - 14, bottom = h - 24;
    const low = Math.min(...values), high = Math.max(...values);
    const rough = Math.max(1, (high - low) / 3);
    const magnitude = 10 ** Math.floor(Math.log10(rough));
    const interval = ([1, 2, 2.5, 5, 10].find(n => n >= rough / magnitude) ?? 10) * magnitude;
    const min = fixed ? fixed[0] : Math.max(0, Math.floor(low / interval) * interval);
    const max = fixed ? fixed[1] : Math.max(min + interval * 2, Math.ceil(high / interval) * interval);
    const tick = value => number(value, value % 1 ? 1 : 0) + (unit === "%" ? "%" : "");
    const left = Math.max(36, Math.ceil(ctx.measureText(tick(max)).width) + 10);
    const x = index => labels.length === 1 ? (left + right) / 2 : left + (right - left) * index / (labels.length - 1);
    const y = value => bottom - (bottom - top) * (value - min) / (max - min);
    ctx.textAlign = "right";
    const gridSteps = fixed ? 4 : Math.round((max - min) / interval);
    for (let i = 0; i <= gridSteps; i += 1) {
      const value = min + (max - min) * i / gridSteps;
      const py = y(value);
      ctx.strokeStyle = i === 0 ? "#dce5df" : "#edf0ed";
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(left, py);
      ctx.lineTo(right, py);
      ctx.stroke();
      ctx.fillText(tick(value), left - 7, py + 4);
    }
    const tickCount = Math.min(labels.length, w < 430 ? 5 : 7);
    for (let i = 0; i < tickCount; i += 1) {
      const index = tickCount === 1 ? 0 : Math.round(i * (labels.length - 1) / (tickCount - 1));
      ctx.textAlign = index === labels.length - 1 && labels.length > 1 ? "right" : "center";
      ctx.fillText(labels[index], x(index), bottom + 19);
    }
    for (const trace of traces) {
      const runs = [];
      for (const [index, value] of trace.values.entries()) {
        if (value == null) continue;
        if (index === 0 || trace.values[index - 1] == null) runs.push([]);
        runs.at(-1).push([x(index), y(value), index]);
      }
      for (const run of runs) {
        const [[firstX, firstY]] = run;
        const [lastX, lastY, lastIndex] = run.at(-1);
        const open = partial[lastIndex];
        if (trace.area && run.length > 1) {
          ctx.beginPath();
          ctx.moveTo(firstX, bottom);
          for (const [px, py] of run) ctx.lineTo(px, py);
          ctx.lineTo(lastX, bottom);
          ctx.closePath();
          ctx.fillStyle = "#e1f3e9";
          ctx.fill();
        }
        ctx.strokeStyle = trace.color;
        ctx.fillStyle = trace.color;
        ctx.lineWidth = 1.8;
        ctx.lineJoin = "round";
        ctx.beginPath();
        ctx.moveTo(firstX, firstY);
        for (const [px, py] of run.slice(1, open ? -1 : undefined)) ctx.lineTo(px, py);
        ctx.stroke();
        if (open && run.length > 1) {
          const [px, py] = run.at(-2);
          ctx.beginPath();
          ctx.setLineDash([3, 3]);
          ctx.moveTo(px, py);
          ctx.lineTo(lastX, lastY);
          ctx.stroke();
          ctx.setLineDash([]);
        }
        ctx.beginPath();
        ctx.arc(lastX, lastY, 3, 0, 2 * Math.PI);
        if (open) ctx.fillStyle = "#fff";
        ctx.fill();
        if (open) ctx.stroke();
      }
    }
    function show(index) {
      canvas.dataset.point = index;
      const values = traces.filter(trace => trace.values[index] != null).map(trace =>
        node("span", trace.label + " " + number(trace.values[index], 1) + (unit === "%" ? "%" : " " + unit))
      );
      tip.replaceChildren(node("strong", labels[index] + " UTC"), ...(values.length ? values : [node("span", "No valid readings")]));
      if (details[index]) tip.append(node("small", details[index]));
      const position = canvas.offsetLeft + x(index);
      cursor.style.left = position + "px";
      tip.hidden = cursor.hidden = false;
      const nextToPoint = position + 12;
      const edge = plot.clientWidth - tip.offsetWidth - 8;
      tip.style.left = Math.max(8, nextToPoint <= edge ? nextToPoint : position - tip.offsetWidth - 12) + "px";
    }
    canvas.onpointermove = canvas.onpointerdown = event => show(Math.max(0, Math.min(labels.length - 1,
      Math.round((event.offsetX - left) / (right - left) * (labels.length - 1)))));
    canvas.onpointerleave = canvas.onblur = hide;
    canvas.onfocus = () => show(labels.length - 1);
    canvas.onkeydown = event => {
      if (event.key === "Escape") { hide(); return; }
      if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      event.preventDefault();
      const step = event.key === "ArrowLeft" ? -1 : 1;
      show(Math.max(0, Math.min(labels.length - 1, Number(canvas.dataset.point) + step)));
    };
    if (!tip.hidden) show(Math.min(labels.length - 1, Number(canvas.dataset.point)));
  };
  plots.set(canvas, draw);
  draw();
}
function age() {
  return telemetry.data?.age_seconds == null
    ? Infinity
    : Math.max(0, telemetry.data.age_seconds + (Date.now() - telemetry.received) / 1000);
}
function state(pump) {
  return pump && !telemetry.error && Math.round(age()) + telemetry.data.event_second - pump.event_second <= 30
    ? pump.status || "UNKNOWN" : "UNKNOWN";
}
function pumpStatus(pump) {
  if (telemetry.error) return tag("Unavailable", "bad");
  if (Math.round(age()) + telemetry.data.event_second - pump.event_second > 30) return tag("Stale", "warn");
  const code = state(pump);
  if (code === "UNKNOWN") return tag("Unknown", "quiet");
  if (code === "DOWN") {
    const label = {PLANNED: "Planned stop", UNPLANNED: "Unplanned down"}[pump.reason] || "Down";
    return tag(label, pump.reason === "PLANNED" ? "warn" : "bad");
  }
  return code === "RUN" ? tag("Running", "good") : tag("Idle", "quiet");
}
function refreshStatus() {
  const data = telemetry.data;
  const status = el("source-status");
  let tone = "waiting", title = "Waiting for telemetry", detail = "Spark telemetry";
  if (telemetry.error) {
    tone = "error";
    title = "Telemetry unavailable";
    detail = data?.run_id ? "Last reading retained" : "Spark telemetry";
  } else if (data?.run_id) {
    const stale = age() > 30;
    tone = stale ? "stale" : "online";
    title = stale ? "Telemetry stale" : "Telemetry online";
    detail = stale ? "Last event over 30 s old" : "Spark telemetry";
  } else if (!data) {
    title = "Connecting";
  }
  status.dataset.state = tone;
  set("connection", title);
  set("source-detail", detail);
  const stamp = data?.event_second ? utc(data.event_second) + " UTC" : "Waiting for telemetry";
  set("event-time", stamp);
}
function blank(source, fallback) {
  return source.error ? "Source unavailable" : !source.data ? "Loading data…" : fallback;
}
function coverage(row) {
  if (!row) return "—";
  const seconds = row.minutes * 60;
  const open = windowOpen(row);
  return (open ? "In progress · " : "") + row.valid_seconds + "/" + seconds + " valid s";
}
function windowOpen(row) {
  return row && telemetry.data.event_second < row.window_start + row.minutes * 60 - 1;
}
function liveTrend(mode, pump) {
  const spec = modes[mode];
  const target = mode === "flow" ? station : pump;
  const found = (telemetry.data?.windows || []).filter(row => row.metric === spec.metric && row.target_id === target);
  const minute = found.filter(row => row.minutes === 1);
  const stats = found.filter(row => row.minutes === 10).at(-1);
  const byMinute = new Map(minute.map(row => [row.window_start, row]));
  const first = minute[0]?.window_start;
  const last = minute.at(-1)?.window_start;
  const seconds = minute.length ? Array.from({length: (last - first) / 60 + 1}, (_, i) => first + i * 60) : [];
  const traces = [{
    label: "1 min mean", color: palette[0], area: mode === "flow",
    values: seconds.map(second => byMinute.get(second)?.avg_value ?? null)
  }];
  if (mode === "current") traces.push({
    label: "1 min peak", color: palette[2], values: seconds.map(second => byMinute.get(second)?.max_value ?? null)
  });
  const windows = seconds.map(second => byMinute.get(second));
  return {traces, labels: seconds.map(second => utc(second).slice(11, 16)), unit: spec.unit, stats,
    partial: windows.map(windowOpen), details: windows.map(coverage)};
}
function renderOverviewTrend() {
  const {traces, labels, unit, stats, details, partial} = liveTrend(overviewMode, el("overview-pump").value);
  const mean = traces[0].values.at(-1);
  set("overview-trend-title", modes[overviewMode].label + " trend");
  set("overview-trend-description", "One-minute windows · " + unit + " · UTC");
  set("overview-mean", mean == null ? "—" : number(mean, 1) + " " + unit);
  set("overview-mean-label", partial.at(-1) ? "Partial 1 min mean" : "Latest 1 min mean");
  el("overview-pump-control").hidden = overviewMode !== "current";
  for (const button of document.querySelectorAll("[data-trend]")) {
    button.setAttribute("aria-pressed", String(button.dataset.trend === overviewMode));
  }
  legend("overview-legend", traces, stats ? "10 min " + number(stats.avg_value, 1) + " " + unit + " · " + coverage(stats) : "");
  chart("overview-chart", labels, traces, {unit, details, partial});
}
function renderPumpTrend() {
  const pump = el("trend-pump").value;
  const {traces, labels, unit, stats, details, partial} = liveTrend("current", pump);
  legend("current-legend", traces, "Current in A · UTC");
  chart("current-chart", labels, traces, {unit, details, partial});
  set("pump-window-title", pump + " · 10-minute window");
  set("window-mean", stats?.avg_value == null ? "—" : number(stats.avg_value, 1) + " A");
  set("window-peak", stats?.max_value == null ? "—" : number(stats.max_value, 1) + " A");
  set("window-coverage", coverage(stats));
  const meter = el("window-meter");
  meter.hidden = !stats;
  meter.value = stats?.valid_seconds ?? 0;
}
function renderPumpTable() {
  const data = telemetry.data;
  const list = [...(data?.pumps || [])].sort((a, b) => a.pump.localeCompare(b.pump));
  table("pump-rows", list.map(p => [
    asset(p.pump), pumpStatus(p), number(p.suction, 2), number(p.discharge, 2),
    number(p.flow, 1), number(p.current, 1), number(p.temperature, 1),
    Number.isFinite(age()) ? number(age() + data.event_second - p.event_second) : "—"
  ]), blank(telemetry, "No aligned pump telemetry"));
  table("overview-pumps", list.map(p => [
    asset(p.pump), pumpStatus(p), number(p.flow, 1), number(p.suction, 2), number(p.current, 1),
    number(p.discharge, 2), number(p.temperature, 1)
  ]), blank(telemetry, "No aligned pump telemetry"));
}
function alarmTime(second, compact) {
  const formatted = utc(second);
  const time = node("time", compact ? formatted.slice(11) : formatted + " UTC");
  time.dateTime = new Date(second * 1000).toISOString();
  time.title = formatted + " UTC";
  return time;
}
function alarmList(id, alarms, empty, {archived = false, compact = false} = {}) {
  const box = el(id);
  if (!alarms.length) {
    box.replaceChildren(node("li", empty, "empty"));
    return;
  }
  const focus = box.contains(document.activeElement) ? document.activeElement.dataset.alarm : null;
  box.replaceChildren(...alarms.map(a => {
    const line = node("li", null, "alarm-item");
    const active = !archived && a.closed == null;
    const pump = archived ? a.pump_id : a.pump;
    line.dataset.active = String(active);
    const mark = archived ? node("span", null, "archive-mark")
      : el(active ? "alarm-warning" : "alarm-cleared").content.firstElementChild.cloneNode(true);
    mark.setAttribute("aria-hidden", "true");
    const content = node("div");
    content.append(node("strong", archived ? a.label : alarmNames[a.code] || a.code));
    const context = node("small", null, "alarm-context");
    if (compact || archived) {
      context.append(pump);
      if (compact) context.append(" · ", node("span", active ? "Active" : "Cleared", "alarm-life"));
    } else {
      const link = asset(pump);
      link.dataset.alarm = [pump, a.code, a.opened].join("/");
      context.append(link, tag(active ? "Active" : "Cleared", active ? "warn" : "quiet"));
    }
    content.append(context);
    const timings = node("div", null, "alarm-timing");
    timings.append(alarmTime(a.opened, compact));
    if (!compact && !archived && a.closed != null) {
      const closed = node("small", "Cleared ");
      closed.append(alarmTime(a.closed, true));
      timings.append(closed);
    }
    line.append(mark, content, timings);
    return line;
  }));
  if (focus) [...box.querySelectorAll("[data-alarm]")].find(link => link.dataset.alarm === focus)?.focus({preventScroll: true});
}
function renderRecent() {
  const recent = [...(telemetry.data?.alerts || [])].sort((a, b) => b.opened - a.opened).slice(0, 4);
  alarmList("recent-alerts", recent, blank(telemetry, "No alerts in this run"), {compact: true});
}
function renderOverview() {
  const data = telemetry.data;
  const latest = data?.windows.filter(row => row.target_id === station && row.minutes === 1).at(-1);
  const flow = el("station-flow");
  flow.replaceChildren(latest?.latest_value == null ? "—" : number(latest.latest_value, 1));
  if (latest?.latest_value != null) flow.append(" ", node("span", "m³/h", "unit"));
  set("flow-coverage", latest?.latest_reporting_pumps != null
    ? latest.latest_reporting_pumps + "/" + pumps.length + " flowmeters"
    : "Awaiting flowmeter readings");
  set("active-alerts", data?.run_id ? number(data.active_alerts) : "—");
  el("active-alerts").dataset.alerting = String(Boolean(data?.active_alerts));
  set("alert-foot", data?.run_id ? (data.active_alerts ? "Requires attention" : "No active alarms") : "Awaiting alarm data");
  const byId = new Map((data?.pumps || []).map(p => [p.pump, p]));
  const count = {};
  for (const pump of pumps) {
    const key = state(byId.get(pump));
    count[key] = (count[key] || 0) + 1;
  }
  const groups = motorStates.map(([key, label, color]) => ({label, color, count: count[key] || 0}));
  const statusList = el("status-breakdown");
  if (data?.run_id) {
    statusList.replaceChildren(...groups.map(group => {
      const line = node("li");
      const dot = node("i", null, "dot");
      dot.style.background = "var(" + group.color + ")";
      dot.setAttribute("aria-hidden", "true");
      line.append(dot, node("span", group.label), node("strong", number(group.count)));
      return line;
    }));
    el("status-meter").replaceChildren(...groups.flatMap(group => Array.from({length: group.count}, () => {
      const segment = node("span");
      segment.style.background = "var(" + group.color + ")";
      return segment;
    })));
  } else {
    statusList.replaceChildren(node("li", blank(telemetry, "No readings"), "muted"));
    el("status-meter").replaceChildren();
  }
  renderPumpTable();
  renderRecent();
  renderOverviewTrend();
}
function renderAlerts() {
  const filter = el("alert-filter").value;
  const live = telemetry.data;
  const active = live?.active_alerts;
  set("live-alert-summary", live?.run_id ? number(active) + (active === 1 ? " active alert" : " active alerts") : "Waiting for a live run");
  const matches = (live?.alerts || []).filter(a => filter === "all" || (filter === "active" ? a.closed == null : a.closed != null));
  alarmList("live-alarms", matches, blank(telemetry, filter === "all" ? "No alerts in this run" : "No matching alerts"));
  alarmList("history-alarms", warehouse.data?.alerts || [], blank(warehouse, "No historical alerts"), {archived: true});
}
function renderAvailability() {
  const records = warehouse.data?.availability || [];
  const day = records.map(record => record.calendar_date).sort().at(-1);
  const latest = records.filter(record => record.calendar_date === day);
  const eligible = latest.reduce((sum, record) => sum + Number(record.run_seconds) + Number(record.unplanned_seconds), 0);
  const running = latest.reduce((sum, record) => sum + Number(record.run_seconds), 0);
  set("station-availability", eligible ? number(100 * running / eligible, 1) + "%" : "—");
  set("availability-date", day ? dateLabel(day) + " · UTC" : (warehouse.error ? "Warehouse unavailable" : "Awaiting warehouse data"));
}
function renderHistory() {
  const data = warehouse.data;
  const filter = el("history-pump").value;
  const records = data?.availability || [];
  const days = [...new Set(records.map(row => row.calendar_date))].sort();
  const visible = records.filter(row => !filter || row.pump_id === filter);
  const byDay = new Map(visible.map(row => [row.pump_id + "/" + row.calendar_date, row.availability]));
  const traces = pumps.filter(p => visible.some(row => row.pump_id === p)).map(p => ({
    label: p, color: palette[pumps.indexOf(p)], values: days.map(day => {
      const value = byDay.get(p + "/" + day);
      return value == null ? null : value * 100;
    })
  }));
  const values = traces.flatMap(trace => trace.values.filter(value => value != null));
  const min = values.length ? Math.min(95, Math.floor(Math.min(...values) / 5) * 5) : 0;
  chart("availability-chart", days.map(day => day.slice(5)), traces, {unit: "%", fixed: [min, 100], source: warehouse});
  legend("history-legend", traces);
  table("days", visible.map(row => {
    const availability = row.availability == null ? "—" : number(row.availability * 100, 2) + "%";
    return [
      row.calendar_date, row.pump_id,
      row.unplanned_seconds > 0 ? node("strong", availability, "availability-loss") : availability,
      number((86400 - row.unknown_seconds) / 864, 1) + "%"
    ];
  }), blank(warehouse, "No availability for this selection"));
  const ranking = data?.ranking || [];
  const longest = Math.max(1, ...ranking.map(row => row.downtime_seconds));
  table("ranking", ranking.map(row => [
    row.pump_id, barValue(number(row.downtime_seconds / 60, 1), row.downtime_seconds / longest), number(row.alerts)
  ]), blank(warehouse, "No loaded dates"));
  set("history-period", days.length ? days[0] + (days.length > 1 ? " – " + days.at(-1) : "") : "");
}
function barValue(value, ratio) {
  const item = node("span", null, "bar-value");
  const bar = node("span", null, "data-bar");
  bar.style.setProperty("--fill", 100 * ratio + "%");
  bar.setAttribute("aria-hidden", "true");
  item.append(bar, node("span", value, "bar-number"));
  return item;
}
function renderQuality() {
  const quality = warehouse.data?.quality || [];
  table("quality-rows", quality.map(row => [
    textIssue(row.issue), number(row.injected), number(row.detected), number(row.matched)
  ]), blank(warehouse, "No warehouse audit available"));
  set("quality-coverage", quality.length ? "Counts are per delivery. Matched flags agree with the injection manifest." : "");
  const flags = telemetry.data?.quality || [];
  const largest = Math.max(1, ...flags.map(row => row.messages));
  el("live-quality").replaceChildren(...(flags.length ? flags.map(row => {
    const item = node("li");
    item.append(node("span", textIssue(row.issue)), barValue(number(row.messages), row.messages / largest));
    return item;
  }) : [node("li", blank(telemetry, "No quality flags in this run"), "empty")]));
}

function render() {
  refreshStatus();
  const notice = el("page-notice");
  const liveVisible = page !== "history";
  const historyVisible = page !== "pumps";
  const messages = [];
  if (telemetry.error && liveVisible) messages.push(telemetry.data ? "Live request failed. Showing the last received readings." : "Live telemetry is unavailable.");
  if (!telemetry.error && liveVisible && age() > 30 && telemetry.data?.run_id) messages.push("Live telemetry is over 30 seconds old.");
  if (warehouse.error && historyVisible) messages.push(warehouse.data ? "Warehouse request failed. Showing the last loaded dataset." : "Warehouse data is unavailable.");
  notice.hidden = messages.length === 0;
  notice.dataset.kind = telemetry.error && liveVisible || warehouse.error && historyVisible ? "error" : "warning";
  notice.textContent = messages.join(" ");
  if (page === "overview") { renderOverview(); renderAvailability(); }
  if (page === "pumps") { renderPumpTable(); renderPumpTrend(); }
  if (page === "alerts") renderAlerts();
  if (page === "history") renderHistory();
  if (page === "quality") renderQuality();
}
async function fetchData(url) {
  const response = await fetch(url, {cache: "no-store", signal: AbortSignal.timeout(8000)});
  if (!response.ok) throw Error("HTTP " + response.status);
  return response.json();
}
async function refreshLive() {
  if (telemetry.pending) return;
  telemetry.pending = true;
  try {
    telemetry.data = await fetchData("/api/live");
    telemetry.received = Date.now();
    telemetry.error = false;
  } catch {
    telemetry.error = true;
  } finally {
    telemetry.pending = false;
    if (page === "history") refreshStatus();
    else render();
  }
}
async function refreshHistory(run = warehouse.data?.run_id) {
  const sequence = ++warehouse.sequence;
  const select = el("history-run");
  warehouse.pending = true;
  try {
    const data = await fetchData("/api/history" + (run ? "?run=" + encodeURIComponent(run) : ""));
    if (sequence !== warehouse.sequence) return;
    warehouse.data = data;
    warehouse.error = false;
    select.replaceChildren(...data.datasets.map(dataset => new Option(
      dataset.run_id + " · " + dataset.days + "d",
      dataset.run_id, false, dataset.run_id === data.run_id
    )));
    if (!data.datasets.length) select.add(new Option("No datasets", ""));
    select.disabled = !data.datasets.length;
  } catch {
    if (sequence !== warehouse.sequence) return;
    warehouse.error = true;
    if (warehouse.data?.run_id) select.value = warehouse.data.run_id;
  } finally {
    if (sequence === warehouse.sequence) {
      warehouse.pending = false;
      render();
    }
  }
}
function setMenu(open) {
  el("nav-toggle").setAttribute("aria-expanded", String(open));
  document.querySelector(".sidebar").dataset.open = String(open);
}
function navigate(focus = false) {
  const name = location.hash.slice(1);
  if (name === "main") return;
  page = Object.hasOwn(pages, name) ? name : "overview";
  for (const key of Object.keys(pages)) el(key).hidden = key !== page;
  for (const link of nodeLinks) {
    if (link.dataset.view === page) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  el("history-control").hidden = !["history", "quality", "alerts"].includes(page);
  el("event-time").hidden = page === "history" || page === "quality";
  document.title = "AquaGuard · " + pages[page];
  set("page-title", pages[page]);
  setMenu(false);
  if (focus) {
    el("page-title").focus({preventScroll: true});
    window.scrollTo(0, 0);
  }
  render();
  if (page !== "pumps" && !warehouse.data && !warehouse.pending) refreshHistory();
}

for (const link of nodeLinks) link.addEventListener("click", () => setMenu(false));
el("nav-toggle").addEventListener("click", () => setMenu(el("nav-toggle").getAttribute("aria-expanded") === "false"));
document.addEventListener("keydown", event => {
  if (event.key === "Escape" && el("nav-toggle").getAttribute("aria-expanded") === "true") {
    setMenu(false);
    el("nav-toggle").focus();
  }
});
window.addEventListener("hashchange", () => navigate(true));
el("refresh").addEventListener("click", async () => {
  const button = el("refresh");
  button.disabled = true;
  try {
    const requests = [];
    if (page !== "history") requests.push(refreshLive());
    if (page !== "pumps") requests.push(refreshHistory());
    await Promise.all(requests);
  } finally {
    button.disabled = false;
  }
});
for (const button of document.querySelectorAll("[data-trend]")) {
  button.addEventListener("click", () => {
    overviewMode = button.dataset.trend;
    renderOverviewTrend();
  });
}
el("trend-pump").addEventListener("change", renderPumpTrend);
el("overview-pump").addEventListener("change", renderOverviewTrend);
el("history-run").addEventListener("change", event => refreshHistory(event.target.value));
el("history-pump").addEventListener("change", renderHistory);
el("alert-filter").addEventListener("change", renderAlerts);
const resize = new ResizeObserver(() => {
  for (const [canvas, draw] of plots) if (canvas.getBoundingClientRect().width > 0) draw();
});
for (const canvas of document.querySelectorAll("canvas")) resize.observe(canvas);
navigate();
refreshLive();
setInterval(refreshLive, 5000);

