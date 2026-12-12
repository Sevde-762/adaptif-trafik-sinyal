-- =====================================================================
-- 3) UYGULANAN SİNYAL KOMUTLARI (sumo-bridge -> signal-applied topic'i)
--    Uçtan uca gecikme burada hesaplanır.
-- =====================================================================

-- Asıl tablo
CREATE TABLE IF NOT EXISTS traffic.signal_applied
(
    decision_id         String,
    tls_id              LowCardinality(String),
    program_id          LowCardinality(String),
    status              LowCardinality(String),
    sim_time            Float64,
    source_produced_at  DateTime64(3),
    decided_at          DateTime64(3),
    applied_at          DateTime64(3),
    e2e_latency_ms      Int64,
    apply_latency_ms    Int64,
    inserted_at         DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (tls_id, applied_at);

-- Dinleyici tablo
CREATE TABLE IF NOT EXISTS traffic.signal_applied_queue
(
    decision_id            String,
    tls_id                 String,
    program_id             String,
    status                 String,
    sim_time               Float64,
    source_produced_at_ms  UInt64,
    decided_at_ms          UInt64,
    applied_at_ms          UInt64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'signal-applied',
    kafka_group_name = 'clickhouse-signal-applied',
    kafka_format = 'JSONEachRow',
    kafka_skip_broken_messages = 10;

-- Aktarıcı: zamanları çevirir ve gecikmeleri hesaplar
CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.signal_applied_mv
TO traffic.signal_applied AS
SELECT
    decision_id,
    tls_id,
    program_id,
    status,
    sim_time,
    fromUnixTimestamp64Milli(toInt64(source_produced_at_ms)) AS source_produced_at,
    fromUnixTimestamp64Milli(toInt64(decided_at_ms))         AS decided_at,
    fromUnixTimestamp64Milli(toInt64(applied_at_ms))         AS applied_at,
    toInt64(applied_at_ms) - toInt64(source_produced_at_ms)  AS e2e_latency_ms,
    toInt64(applied_at_ms) - toInt64(decided_at_ms)          AS apply_latency_ms
FROM traffic.signal_applied_queue;