-- =====================================================================
-- ClickHouse şeması: ClickHouse ilk açılışta bu dosyayı otomatik çalıştırır
-- =====================================================================

CREATE DATABASE IF NOT EXISTS traffic;

-- ---------------------------------------------------------------------
-- 1) KAVŞAK GÖSTERGELERİ (Spark -> traffic-metrics topic'i)
-- ---------------------------------------------------------------------

-- Asıl tablo: veriler burada kalıcı olarak saklanır
CREATE TABLE IF NOT EXISTS traffic.traffic_metrics
(
    window_start       DateTime64(3),
    window_end         DateTime64(3),
    tls_id             LowCardinality(String),
    program_id         LowCardinality(String),
    sample_count       UInt32,
    avg_queue_length   Float64,
    max_queue_length   UInt32,
    avg_waiting_time   Float64,
    avg_speed          Nullable(Float64),
    avg_occupancy      Float64,
    avg_vehicle_count  Float64,
    sim_time_end       Float64,
    last_produced_at   DateTime64(3),
    processed_at       DateTime64(3),
    inserted_at        DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (tls_id, window_start);

-- Dinleyici tablo: Kafka'daki topic'i okur, veri saklamaz
CREATE TABLE IF NOT EXISTS traffic.traffic_metrics_queue
(
    window_start_ms      UInt64,
    window_end_ms        UInt64,
    tls_id               String,
    program_id           String,
    sample_count         UInt32,
    avg_queue_length     Float64,
    max_queue_length     UInt32,
    avg_waiting_time     Float64,
    avg_speed            Nullable(Float64),
    avg_occupancy        Float64,
    avg_vehicle_count    Float64,
    sim_time_end         Float64,
    last_produced_at_ms  UInt64,
    processed_at_ms      UInt64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'traffic-metrics',
    kafka_group_name = 'clickhouse-traffic-metrics',
    kafka_format = 'JSONEachRow',
    kafka_skip_broken_messages = 10;

-- Aktarıcı: dinleyiciye gelen her mesajı asıl tabloya yazar
CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.traffic_metrics_mv
TO traffic.traffic_metrics AS
SELECT
    fromUnixTimestamp64Milli(toInt64(window_start_ms))     AS window_start,
    fromUnixTimestamp64Milli(toInt64(window_end_ms))       AS window_end,
    tls_id,
    program_id,
    sample_count,
    avg_queue_length,
    max_queue_length,
    avg_waiting_time,
    avg_speed,
    avg_occupancy,
    avg_vehicle_count,
    sim_time_end,
    fromUnixTimestamp64Milli(toInt64(last_produced_at_ms)) AS last_produced_at,
    fromUnixTimestamp64Milli(toInt64(processed_at_ms))     AS processed_at
FROM traffic.traffic_metrics_queue;

-- ---------------------------------------------------------------------
-- 2) SİNYAL KARARLARI (karar servisi -> signal-commands topic'i)
-- ---------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS traffic.signal_decisions
(
    decision_id          String,
    tls_id               LowCardinality(String),
    previous_program_id  LowCardinality(String),
    program_id           LowCardinality(String),
    density_level        LowCardinality(String),
    reason               String,
    window_end           DateTime64(3),
    source_produced_at   DateTime64(3),
    decided_at           DateTime64(3),
    inserted_at          DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (tls_id, decided_at);

CREATE TABLE IF NOT EXISTS traffic.signal_decisions_queue
(
    decision_id            String,
    tls_id                 String,
    previous_program_id    String,
    program_id             String,
    density_level          String,
    reason                 String,
    window_end_ms          UInt64,
    source_produced_at_ms  UInt64,
    decided_at_ms          UInt64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'signal-commands',
    kafka_group_name = 'clickhouse-signal-decisions',
    kafka_format = 'JSONEachRow',
    kafka_skip_broken_messages = 10;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.signal_decisions_mv
TO traffic.signal_decisions AS
SELECT
    decision_id,
    tls_id,
    previous_program_id,
    program_id,
    density_level,
    reason,
    fromUnixTimestamp64Milli(toInt64(window_end_ms))         AS window_end,
    fromUnixTimestamp64Milli(toInt64(source_produced_at_ms)) AS source_produced_at,
    fromUnixTimestamp64Milli(toInt64(decided_at_ms))         AS decided_at
FROM traffic.signal_decisions_queue;