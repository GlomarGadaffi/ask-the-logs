-- Dataset: lte_sigint    Tables: lte_sigint.lte_captures, lte_sigint.rayhunter_alerts
--
-- Derived from sources.py SOURCE_CATALOG["lte_cellular"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- The catalog states that Rayhunter data in clarksburg-steward is SYNTHETIC.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS lte_sigint;

CREATE TABLE IF NOT EXISTS `lte_sigint.lte_captures` (
  ts            TIMESTAMP, -- Capture timestamp (UTC)
  rnti          INT64,     -- Radio Network Temporary Identifier (cell-specific, temporary)
  cell_id       STRING,    -- Serving cell E-UTRAN Cell Global ID
  tmsi          STRING,    -- Temporary Mobile Subscriber Identity (nullable)
  imsi_fragment STRING,    -- Partial IMSI observed (nullable — indicates IMSI request)
  band          INT64,     -- LTE band number (e.g. 12, 66, 71)
  earfcn        INT64,     -- E-UTRA Absolute Radio Frequency Channel Number
  latitude      FLOAT64,   -- Capture location (nullable)
  longitude     FLOAT64,   -- Capture location (nullable)
  sensor_id     STRING     -- Which RTL-SDR/UHD capture device
)
PARTITION BY DATE(ts)
CLUSTER BY band, earfcn, cell_id;

CREATE TABLE IF NOT EXISTS `lte_sigint.rayhunter_alerts` (
  ts                 TIMESTAMP, -- Alert timestamp (UTC)
  cell_id            STRING,    -- Suspect cell tower E-UTRAN CGI
  suspicious_event   STRING,    -- Event class (IMSI_REQUEST, DOWNGRADE_DETECTED, ...)
  imsi_request       BOOL,      -- True = IMSI was explicitly requested
  downgrade_detected BOOL,      -- True = network downgrade attack detected
  anomaly_score      FLOAT64,   -- 0.0–1.0 confidence that this is a cell-site simulator
  latitude           FLOAT64,   -- Approximate cell location (nullable)
  longitude          FLOAT64,   -- Approximate cell location (nullable)
  sensor_id          STRING     -- Which Rayhunter device
)
PARTITION BY DATE(ts)
CLUSTER BY suspicious_event, cell_id;
