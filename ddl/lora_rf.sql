-- Dataset: lora_rf    Table: lora_rf.sweeps
--
-- Derived from sources.py SOURCE_CATALOG["lora_sweep"], the normative schema. Column names
-- and types are the catalog's, in its order; comments shorten its
-- descriptions. tests/test_ddl.py fails if the two disagree. Edit sources.py first.
--
-- No lora_rf.iq_analysis table is created. Issue #10 asks for one, but the catalog
-- records that nothing emits I/Q analysis rows and tells the agent not to query it.
--
-- The catalog gives no NOT NULL, partition or cluster spec for this dataset:
--   * every column is left nullable
--   * PARTITION BY DATE(ts) follows issue #1
--   * CLUSTER BY is a choice made here, mostly from what the catalog's example
--     queries filter and group by; review it before creating the table

CREATE SCHEMA IF NOT EXISTS lora_rf;

CREATE TABLE IF NOT EXISTS `lora_rf.sweeps` (
  ts          TIMESTAMP, -- Wall clock (assigned at host ingestion, UTC)
  e           STRING,    -- Event type: cad_hit, rx_ok, rx_fail, sweep_done, ready
  t_ms        INT64,     -- Millis since ESP32 boot at event time
  sw          INT64,     -- Sweep iteration number (increments after each full sweep)
  freq        FLOAT64,   -- Center frequency in MHz (e.g. 915.250)
  sf          INT64,     -- Spreading Factor: 7–12. Higher = longer range, lower data rate.
  bw          FLOAT64,   -- Bandwidth in kHz: 125.0, 250.0, or 500.0.
  cr          STRING,    -- Coding Rate: "4/5", "4/6", "4/7", "4/8". Lower = more redundancy.
  sync_word   STRING,    -- Sync word tried: "0x12" (private LoRa), "0x34" (LoRaWAN public).
  rssi        INT64,     -- RSSI of received/detected signal (dBm, nullable)
  snr         FLOAT64,   -- SNR of received signal (dB, nullable)
  crc         BOOL,      -- True = CRC passed (valid decode). False = CRC fail.
  payload_len INT64,     -- Decoded payload length in bytes (nullable)
  payload_hex STRING,    -- First 64 bytes of payload as hex string (nullable)
  sensor_id   STRING     -- Which sensor unit captured this
)
PARTITION BY DATE(ts)
CLUSTER BY e, sf, sync_word;
