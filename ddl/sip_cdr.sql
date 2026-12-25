-- Dataset: sip_cdr    Table: sip_cdr.calls
--
-- Derived from sources.py SOURCE_CATALOG["sip_voip"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- UNVERIFIED SCHEMA (issue #5). The catalog says no code in the origin repos writes to
-- BigQuery or to sip_cdr.calls; these columns are its declared target, not a confirmed
-- table. It marks contact, sdp, server_id, latitude and longitude NOT EMITTED, and
-- leaves the caller/callee mapping onto extension and contact undefined.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS sip_cdr;

CREATE TABLE IF NOT EXISTS `sip_cdr.calls` (
  ts         TIMESTAMP, -- Call time (UTC)
  call_id    STRING,    -- SIP Call-ID of the dialog
  extension  STRING,    -- Bare extension string; caller or callee is undefined
  contact    STRING,    -- NOT EMITTED as such: no Contact header or SIP URI is recorded
  call_state STRING,    -- pocket-dial result: answered, busy, cancelled, unavailable, failed
  duration_s INT64,     -- Whole seconds of talk time, 0 when never answered
  sdp        STRING,    -- NOT EMITTED: no pocket-dial CDR carries SDP or codec.
  server_id  STRING,    -- NOT EMITTED: no server identifier in any CDR code read.
  latitude   FLOAT64,   -- NOT EMITTED: pocket-dial has no location data.
  longitude  FLOAT64    -- NOT EMITTED: pocket-dial has no location data.
)
PARTITION BY DATE(ts)
CLUSTER BY call_state, extension;
