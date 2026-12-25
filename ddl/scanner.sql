-- Dataset: scanner    Table: scanner.hits
--
-- Derived from sources.py SOURCE_CATALOG["scanner_rf"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS scanner;

CREATE TABLE IF NOT EXISTS `scanner.hits` (
  ts                TIMESTAMP, -- Hit timestamp (UTC, assigned at ingest)
  frequency_or_tgid STRING,    -- Frequency in MHz (conventional) or talkgroup ID (trunked)
  modulation        STRING,    -- AM, FM, WFM, NFM, USB, LSB, P25, DMR, NXDN, MO
  attenuation       STRING,    -- ATT on/off status
  ctcss_dcs         STRING,    -- CTCSS tone or DCS code, empty if carrier-only squelch
  system_name       STRING,    -- System name as programmed in the scanner
  group_name        STRING,    -- Channel group name within the system
  channel_name      STRING,    -- Individual channel name
  squelch_status    STRING,    -- Squelch open/closed indicator
  mute_status       STRING,    -- Mute on/off
  system_tag        STRING,    -- System tag (short label)
  channel_tag       STRING,    -- Channel tag (short label)
  p25_nac           STRING,    -- P25 Network Access Code as hex, empty for non-P25 systems
  scanner_id        STRING     -- Which scanner/host (if multiple units in the field)
)
PARTITION BY DATE(ts)
CLUSTER BY system_name, modulation, frequency_or_tgid, p25_nac;
