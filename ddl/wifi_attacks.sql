-- Dataset: wifi_attacks    Table: wifi_attacks.alerts
--
-- Derived from sources.py SOURCE_CATALOG["wifi_attacks"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS wifi_attacks;

CREATE TABLE IF NOT EXISTS `wifi_attacks.alerts` (
  ts         TIMESTAMP, -- Wall clock when the base station received the alert (UTC)
  sensor_id  INT64,     -- Sensor node ID (1-byte, identifies which physical sensor)
  sig        STRING,    -- Attack signature type (deauth, evil_twin, eapol, ...)
  channel    INT64,     -- 2.4GHz channel (1–13) where the event was observed
  rssi       INT64,     -- RSSI of the triggering frame at the sensor (dBm)
  src_mac    STRING,    -- addr2 (sender MAC) of the suspect frame (XX:XX:XX:XX:XX:XX)
  count      INT64,     -- Frame rate at trigger time (frames/second, for flood sigs)
  uptime_s   INT64,     -- Sensor uptime in seconds at the time of the alert
  base_id    STRING,    -- Which LoRa base station relayed this alert (nullable)
  sensor_lat FLOAT64,   -- Sensor's GPS latitude (nullable, if GPS-equipped)
  sensor_lon FLOAT64    -- Sensor's GPS longitude (nullable)
)
PARTITION BY DATE(ts)
CLUSTER BY sig, sensor_id, src_mac;
