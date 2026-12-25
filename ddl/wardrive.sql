-- Dataset: wardrive    Tables: wardrive.wifi_scans, wardrive.bt_scans
--
-- Derived from sources.py SOURCE_CATALOG["wifi_wardrive"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS wardrive;

CREATE TABLE IF NOT EXISTS `wardrive.wifi_scans` (
  ts           TIMESTAMP, -- Scan timestamp (UTC)
  bssid        STRING,    -- Access point MAC in XX:XX:XX:XX:XX:XX format
  ssid         STRING,    -- Network name (empty string for hidden networks)
  channel      INT64,     -- WiFi channel (1-14 for 2.4GHz, 36-165 for 5GHz, 1-233 for 6GHz)
  band         STRING,    -- '2.4GHz', '5GHz', '6GHz'
  rssi         INT64,     -- RSSI in dBm
  security     STRING,    -- 'OPEN', 'WEP', 'WPA', 'WPA2', 'WPA3', 'WPA2/WPA3'
  capabilities STRING,    -- Raw capability flags (JSON array or space-separated)
  vendor       STRING,    -- OUI-resolved manufacturer name (nullable)
  latitude     FLOAT64,   -- GPS latitude at scan time
  longitude    FLOAT64,   -- GPS longitude at scan time
  altitude_m   FLOAT64,   -- GPS altitude in metres (nullable)
  sensor_id    STRING,    -- Which wardriver unit
  wigle_data   STRING     -- JSON: WiGLE enrichment (nullable)
)
PARTITION BY DATE(ts)
CLUSTER BY security, channel, bssid;

CREATE TABLE IF NOT EXISTS `wardrive.bt_scans` (
  ts        TIMESTAMP, -- Scan timestamp (UTC)
  mac       STRING,    -- Bluetooth MAC in XX:XX:XX:XX:XX:XX
  name      STRING,    -- Device name (nullable)
  vendor    STRING,    -- OUI-resolved manufacturer (nullable)
  rssi      INT64,     -- RSSI in dBm
  latitude  FLOAT64,   -- GPS latitude at scan time
  longitude FLOAT64,   -- GPS longitude at scan time
  sensor_id STRING     -- Which wardriver unit
)
PARTITION BY DATE(ts)
CLUSTER BY mac;
