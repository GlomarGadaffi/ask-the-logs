-- Dataset: p25_control    Table: p25_control.events
--
-- Derived from sources.py SOURCE_CATALOG["p25_control"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS p25_control;

CREATE TABLE IF NOT EXISTS `p25_control.events` (
  ts            TIMESTAMP, -- ISO 8601 message decode time (UTC)
  sys           STRING,    -- System short name (from trunk-recorder config)
  nac           STRING,    -- Network Access Code as "0x1234" hex string
  type          STRING,    -- Control channel message type (e.g. GRP_V_CH_GRANT)
  opcode        STRING,    -- Raw TSBK opcode as "0x00" hex (nullable)
  opcode_name   STRING,    -- Human-readable opcode name (nullable)
  source        INT64,     -- Unit ID of the transmitting radio (decimal, nullable)
  talkgroup     INT64,     -- Talkgroup ID (decimal, nullable)
  talkgroup_tag STRING,    -- Alpha tag from talkgroups.csv (human label, nullable)
  freq          FLOAT64,   -- Voice/data channel frequency in MHz (nullable)
  emergency     BOOL,      -- Emergency call flag — officer-down / priority traffic (nullable)
  encrypted     BOOL,      -- Encrypted call flag (nullable)
  duplex        BOOL,      -- Duplex/repeater channel flag (for grants, nullable)
  mode          STRING,    -- Channel mode descriptor (nullable)
  priority      INT64,     -- Call priority level (nullable)
  tdma          BOOL,      -- P25 Phase 2 TDMA (vs. Phase 1 FDMA) (nullable)
  tdma_slot     INT64,     -- TDMA slot number 0 or 1 (P25 Phase 2 only, nullable)
  sys_id        STRING,    -- System ID as hex (nullable, present on RFSS_STS_BCST)
  rfss          INT64,     -- RFSS (RF Sub-System) ID (nullable)
  site_id       INT64,     -- Site ID within the RFSS (nullable)
  wacn          STRING,    -- WACN (Wide Area Communications Network) ID hex (nullable)
  patch         STRING,    -- JSON patch data for PATCH_ADD/DELETE (nullable)
  meta          STRING     -- Additional parser metadata string (nullable)
)
PARTITION BY DATE(ts)
CLUSTER BY type, talkgroup, source;
