-- Dataset: ble_scan    Table: ble_scan.sightings
--
-- Derived from sources.py SOURCE_CATALOG["ble_scan"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS ble_scan;

CREATE TABLE IF NOT EXISTS `ble_scan.sightings` (
  ts         TIMESTAMP, -- Wall clock (assigned by Pi 4 host at ingest, UTC)
  ts_mono_ms INT64,     -- Monotonic milliseconds since ESP32 boot
  seq        INT64,     -- Sequence number from the lawndale-courier emitter
  mac        STRING,    -- BLE MAC address in XX:XX:XX:XX:XX:XX format (uppercase)
  rand       BOOL,      -- True = random/private address; False = public address
  rssi       INT64,     -- RSSI in dBm at the ESP32 scanner (-30 strong, -100 weak)
  name       STRING,    -- Advertised local name (nullable — many devices don't broadcast)
  vendor     STRING,    -- Company name, Apple service type or service UUID name (nullable)
  surv       STRING,    -- Matched surveillance vendor (deflock catalog), NULL for ordinary devices
  sensor_id  STRING,    -- Which ESP32 scanner node captured this sighting
  scan_lat   FLOAT64,   -- Scanner's GPS latitude at capture time (nullable)
  scan_lon   FLOAT64    -- Scanner's GPS longitude at capture time (nullable)
)
PARTITION BY DATE(ts)
CLUSTER BY sensor_id, vendor, mac;
