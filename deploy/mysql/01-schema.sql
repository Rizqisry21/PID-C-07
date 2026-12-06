CREATE DATABASE IF NOT EXISTS aquaguard_master;
USE aquaguard_master;

CREATE TABLE IF NOT EXISTS pump (
    pump_id CHAR(3) PRIMARY KEY,
    station_id CHAR(4) NOT NULL,
    pump_type VARCHAR(32) NOT NULL,
    installed_on DATE NOT NULL,
    service_interval_days SMALLINT UNSIGNED NOT NULL
);
INSERT IGNORE INTO pump VALUES
('P01','ST01','centrifugal','2024-02-12',90), ('P02','ST01','centrifugal','2024-02-12',90),
('P03','ST01','centrifugal','2024-06-03',90), ('P04','ST01','centrifugal','2024-06-03',90),
('P05','ST01','centrifugal','2025-01-20',90);

CREATE TABLE IF NOT EXISTS device (
    device_id VARCHAR(12) PRIMARY KEY,
    pump_id CHAR(3) NOT NULL REFERENCES pump(pump_id),
    kind VARCHAR(16) NOT NULL,
    measurement_location VARCHAR(40) NOT NULL
);
INSERT IGNORE INTO device
SELECT CONCAT(pump_id,'-',suffix), pump_id, kind, location
FROM pump CROSS JOIN (
  SELECT 'PT1' suffix, 'pressure' kind, 'Suction and discharge A' location
  UNION ALL SELECT 'PT2', 'pressure', 'Suction and discharge B'
  UNION ALL SELECT 'FT1', 'flow', 'Discharge line'
  UNION ALL SELECT 'MT1', 'motor', 'Motor panel'
) AS device_kind;

CREATE TABLE IF NOT EXISTS threshold (name VARCHAR(32) PRIMARY KEY, value DOUBLE NOT NULL);
INSERT IGNORE INTO threshold VALUES
('dry_flow',5), ('dry_current_ratio',0.60), ('healthy_flow',50), ('healthy_suction',0.5),
('cav_suction',0.45), ('cav_flow_sd',15), ('critical_temp',85), ('critical_discharge',7),
('stuck_peer_span',0.02);

USE aquaguard_dw;
CREATE TABLE IF NOT EXISTS dim_machine LIKE aquaguard_master.pump;
CREATE TABLE IF NOT EXISTS dim_sensor (
    device_id VARCHAR(12) PRIMARY KEY, pump_id CHAR(3) NOT NULL, kind VARCHAR(16) NOT NULL,
    measurement_location VARCHAR(40) NOT NULL,
    FOREIGN KEY(pump_id) REFERENCES dim_machine(pump_id)
);
CREATE TABLE IF NOT EXISTS dim_time (
    hour_start BIGINT PRIMARY KEY,
    calendar_date DATE NOT NULL,
    utc_hour TINYINT UNSIGNED NOT NULL,
    INDEX (calendar_date)
);
CREATE TABLE IF NOT EXISTS dim_failure_type (code VARCHAR(20) PRIMARY KEY, label VARCHAR(40) NOT NULL);
INSERT IGNORE INTO dim_failure_type VALUES
('DRY_RUN','Dry-run'), ('CAVITATION','Cavitation'), ('HIGH_TEMP','High motor temperature'),
('HIGH_DISCHARGE','High discharge pressure');

CREATE TABLE IF NOT EXISTS etl_day (
    run_id VARCHAR(80) NOT NULL,
    calendar_date DATE NOT NULL,
    source ENUM('backfill','live') NOT NULL,
    raw_deliveries INT UNSIGNED NOT NULL,
    canonical_samples INT UNSIGNED NOT NULL,
    threshold_config JSON NOT NULL,
    end_state JSON NOT NULL,
    PRIMARY KEY(run_id, calendar_date)
);
CREATE TABLE IF NOT EXISTS fact_machine_hourly (
    run_id VARCHAR(80) NOT NULL,
    pump_id CHAR(3) NOT NULL,
    hour_start BIGINT NOT NULL,
    run_seconds INT UNSIGNED NOT NULL,
    unplanned_seconds INT UNSIGNED NOT NULL,
    planned_seconds INT UNSIGNED NOT NULL,
    idle_seconds INT UNSIGNED NOT NULL,
    unknown_seconds INT UNSIGNED NOT NULL,
    average_current DOUBLE,
    max_current DOUBLE,
    average_flow DOUBLE,
    valid_current_seconds INT UNSIGNED NOT NULL,
    valid_flow_seconds INT UNSIGNED NOT NULL,
    PRIMARY KEY(run_id,pump_id,hour_start),
    INDEX (run_id,hour_start),
    FOREIGN KEY(pump_id) REFERENCES dim_machine(pump_id),
    FOREIGN KEY(hour_start) REFERENCES dim_time(hour_start)
);
CREATE TABLE IF NOT EXISTS fact_downtime_event (
    run_id VARCHAR(80) NOT NULL,
    calendar_date DATE NOT NULL,
    pump_id CHAR(3) NOT NULL,
    hour_start BIGINT NOT NULL,
    started BIGINT NOT NULL,
    ended BIGINT NOT NULL,
    starts_here BOOLEAN NOT NULL,
    PRIMARY KEY(run_id, pump_id, started),
    INDEX (run_id,calendar_date),
    FOREIGN KEY(pump_id) REFERENCES dim_machine(pump_id),
    FOREIGN KEY(hour_start) REFERENCES dim_time(hour_start)
);
CREATE TABLE IF NOT EXISTS fact_alert (
    run_id VARCHAR(80) NOT NULL,
    calendar_date DATE NOT NULL,
    pump_id CHAR(3) NOT NULL,
    hour_start BIGINT NOT NULL,
    code VARCHAR(20) NOT NULL,
    opened BIGINT NOT NULL,
    PRIMARY KEY(run_id,pump_id,code,opened),
    INDEX (run_id,calendar_date),
    FOREIGN KEY(pump_id) REFERENCES dim_machine(pump_id),
    FOREIGN KEY(hour_start) REFERENCES dim_time(hour_start),
    FOREIGN KEY(code) REFERENCES dim_failure_type(code)
);
CREATE TABLE IF NOT EXISTS data_quality_daily (
    run_id VARCHAR(80) NOT NULL,
    calendar_date DATE NOT NULL,
    issue VARCHAR(24) NOT NULL,
    injected INT UNSIGNED NOT NULL,
    detected INT UNSIGNED NOT NULL,
    matched INT UNSIGNED NOT NULL,
    PRIMARY KEY(run_id,calendar_date,issue)
);
CREATE OR REPLACE VIEW availability_daily AS
SELECT run_id, t.calendar_date, pump_id,
       SUM(run_seconds) AS run_seconds, SUM(unplanned_seconds) AS unplanned_seconds,
       SUM(planned_seconds) AS planned_seconds, SUM(idle_seconds) AS idle_seconds,
       SUM(unknown_seconds) AS unknown_seconds,
       CAST(SUM(run_seconds) AS DECIMAL(20,8)) / NULLIF(SUM(run_seconds + unplanned_seconds),0) AS availability
FROM fact_machine_hourly f JOIN dim_time t USING (hour_start)
GROUP BY run_id, t.calendar_date, pump_id;
