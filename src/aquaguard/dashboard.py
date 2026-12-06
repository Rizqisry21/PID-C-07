import sqlite3
from contextlib import closing
from decimal import Decimal
from time import time

import pymysql
from flask import Flask, jsonify, render_template, request

from aquaguard.mysql import connect
from aquaguard.telemetry import PUMPS, STATION

app = Flask(__name__)


def live_db():
    connection = sqlite3.connect("file:/state/live.db?mode=ro", uri=True, timeout=3)
    connection.row_factory = sqlite3.Row
    return connection


def sqlite_rows(connection, sql, args=()):
    return [dict(row) for row in connection.execute(sql, args)]


def sql_rows(connection, sql, args=()):
    with connection.cursor() as cursor:
        cursor.execute(sql, args)
        return [
            {key: float(value) if isinstance(value, Decimal) else value.isoformat() if hasattr(value, "isoformat")
             else value for key, value in row.items()}
            for row in cursor
        ]


@app.errorhandler(sqlite3.Error)
@app.errorhandler(pymysql.MySQLError)
def data_unavailable(error):
    app.logger.warning("Database query failed: %s", error)
    return jsonify(error="Data source unavailable"), 503


@app.get("/")
def dashboard():
    return render_template("control_room.html", pumps=PUMPS, station=STATION)


@app.get("/health")
def health():
    with closing(live_db()) as live, connect() as warehouse:
        live.execute("SELECT event_second FROM pump_live LIMIT 1").fetchone()
        sql_rows(warehouse, "SELECT pump_id FROM aquaguard_master.pump LIMIT 1")
    return jsonify(status="ok")


@app.get("/api/live")
def live():
    with closing(live_db()) as db:
        db.execute("BEGIN")
        latest = db.execute("SELECT run_id,event_second FROM pump_live ORDER BY event_second DESC, run_id DESC LIMIT 1").fetchone()
        if latest is None:
            return jsonify(station=STATION, run_id=None, pumps=[], windows=[], alerts=[], quality=[], active_alerts=0)
        run_id, at = latest
        pumps = sqlite_rows(db, "SELECT * FROM pump_live WHERE run_id=? ORDER BY pump", (run_id,))
        windows = sqlite_rows(db, """
            SELECT target_id,metric,minutes,window_start,avg_value,max_value,latest_value,
                   valid_seconds,observed_seconds,latest_reporting_pumps
            FROM window_metrics WHERE run_id=? AND window_start>=?
            ORDER BY window_start
        """, (run_id, at // 600 * 600 - 600))
        alerts = sqlite_rows(db, """
            SELECT pump,code,opened,closed FROM live_alerts WHERE run_id=?
            ORDER BY closed IS NOT NULL,opened DESC LIMIT 20
        """, (run_id,))
        active = db.execute("SELECT COUNT(*) FROM live_alerts WHERE run_id=? AND closed IS NULL", (run_id,)).fetchone()[0]
        quality = sqlite_rows(db, "SELECT issue,messages FROM quality_counts WHERE run_id=? ORDER BY issue", (run_id,))
    return jsonify(station=STATION, run_id=run_id, event_second=at, age_seconds=max(0, int(time()) - at),
                   pumps=pumps, windows=windows, alerts=alerts, active_alerts=active, quality=quality)


@app.get("/api/history")
def history():
    with connect() as db:
        datasets = sql_rows(db, """
            SELECT run_id,source,MIN(calendar_date) first_day,MAX(calendar_date) last_day,COUNT(*) days
            FROM etl_day GROUP BY run_id,source
            ORDER BY source='backfill' DESC, days DESC,last_day DESC,run_id DESC
        """)
        run = request.args.get("run") or (datasets[0]["run_id"] if datasets else None)
        if run is None:
            return jsonify(run_id=None, datasets=[], availability=[], ranking=[], alerts=[], quality=[])
        if run not in {row["run_id"] for row in datasets}:
            return jsonify(error="Unknown historical run"), 404
        availability = sql_rows(db, """
            SELECT * FROM availability_daily WHERE run_id=%s ORDER BY calendar_date,pump_id
        """, (run,))
        ranking = sql_rows(db, """
            SELECT m.pump_id, COALESCE(d.downtime_seconds,0) downtime_seconds, COALESCE(a.alerts,0) alerts
            FROM dim_machine m
            LEFT JOIN (
                SELECT pump_id,SUM(ended-started) downtime_seconds
                FROM fact_downtime_event WHERE run_id=%s GROUP BY pump_id
            ) d USING(pump_id)
            LEFT JOIN (
                SELECT pump_id,COUNT(*) alerts FROM fact_alert WHERE run_id=%s GROUP BY pump_id
            ) a USING(pump_id)
            ORDER BY downtime_seconds DESC,alerts DESC,pump_id
        """, (run, run))
        alerts = sql_rows(db, """
            SELECT a.pump_id,a.code,f.label,a.opened FROM fact_alert a
            JOIN dim_failure_type f USING(code) WHERE a.run_id=%s ORDER BY a.opened DESC LIMIT 30
        """, (run,))
        quality = sql_rows(db, """
            SELECT issue,SUM(injected) injected,SUM(detected) detected,SUM(matched) matched
            FROM data_quality_daily WHERE run_id=%s GROUP BY issue ORDER BY issue
        """, (run,))
    return jsonify(run_id=run, datasets=datasets, availability=availability, ranking=ranking, alerts=alerts, quality=quality)
