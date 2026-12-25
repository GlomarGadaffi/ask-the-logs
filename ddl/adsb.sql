-- Dataset: adsb    Table: adsb.transponders
--
-- Derived from sources.py SOURCE_CATALOG["adsb"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- The catalog states that all data in this source is SYNTHETIC.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS adsb;

CREATE TABLE IF NOT EXISTS `adsb.transponders` (
  ts                     TIMESTAMP, -- ADS-B frame timestamp (UTC)
  icao_hex               STRING,    -- 24-bit ICAO aircraft address (6-char hex, globally unique)
  callsign               STRING,    -- Flight callsign or registration (nullable)
  altitude_ft            INT64,     -- Barometric altitude in feet (nullable)
  velocity_kts           INT64,     -- Ground speed in knots (nullable)
  aircraft_lat           FLOAT64,   -- Aircraft latitude at this frame
  aircraft_lon           FLOAT64,   -- Aircraft longitude at this frame
  distance_km            FLOAT64,   -- Computed distance from observation node in km
  orbit_pattern          BOOL,      -- True = circular orbit pattern (loitering, not transiting)
  icao_surveillance_flag BOOL,      -- ICAO block associated with government aviation (ILLUSTRATIVE ONLY)
  df                     INT64,     -- Downlink Format (17 = ADS-B extended squitter)
  tc_position            INT64,     -- Type Code for position messages (11 = airborne)
  tc_velocity            INT64,     -- Type Code for velocity messages (19)
  raw_weight             FLOAT64,   -- 0.0–1.0 salience weight from SENTINEL-NODE engine
  tags                   STRING,    -- JSON array of tags
  scenario               STRING,    -- Scenario type that generated this row
  node_lat               FLOAT64,   -- Observation node latitude
  node_lon               FLOAT64,   -- Observation node longitude
  sensor_id              STRING     -- SENTINEL-NODE instance ID
)
PARTITION BY DATE(ts)
CLUSTER BY scenario, icao_hex;
