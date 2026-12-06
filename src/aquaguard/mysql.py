import os

import pymysql

from aquaguard.monitor import DEFAULTS


def connect():
    return pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "mysql"), user=os.environ.get("MYSQL_USER", "aquaguard"),
        password=os.environ["MYSQL_PASSWORD"], database="aquaguard_dw",
        connect_timeout=5, charset="utf8mb4", ssl={"check_hostname": False},
        cursorclass=pymysql.cursors.DictCursor,
    )


def thresholds(connection):
    with connection.cursor() as cursor:
        cursor.execute("SELECT name, value FROM aquaguard_master.threshold")
        values = {row["name"]: float(row["value"]) for row in cursor}
    if set(values) != set(DEFAULTS):
        raise ValueError("master threshold keys differ from the monitor contract")
    return values
