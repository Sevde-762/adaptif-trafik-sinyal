"""
Spark Structured Streaming job
traffic-raw topic'indeki ham kavşak verisini pencere bazında işler,
kavşak düzeyinde trafik göstergelerini hesaplar ve traffic-metrics
topic'ine yazar. (Karar vermez, sadece analiz yapar.)
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType)

# ---------------------------------------------------------------
# Ayarlar: ortam değişkenlerinden okunur
# ---------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic-raw")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "traffic-metrics")
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "10 seconds")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "2 seconds")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "2 seconds")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints/traffic-metrics")

# sumo-bridge'in gönderdiği mesajın yapısı
RAW_SCHEMA = StructType([
    StructField("msg_id", StringType()),
    StructField("produced_at_ms", LongType()),
    StructField("sim_time", DoubleType()),
    StructField("tls_id", StringType()),
    StructField("program_id", StringType()),
    StructField("phase", IntegerType()),
    StructField("vehicle_count", IntegerType()),
    StructField("queue_length", IntegerType()),
    StructField("total_waiting_time", DoubleType()),
    StructField("avg_speed", DoubleType()),
    StructField("occupancy", DoubleType()),
])


def main():
    spark = SparkSession.builder.appName("traffic-metrics").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1) Kafka'dan ham veriyi oku
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2) JSON'u çöz, bozuk mesajları at, olay zamanını oluştur
    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("d"))
        .select("d.*")
        .where(F.col("tls_id").isNotNull() & F.col("produced_at_ms").isNotNull())
        .withColumn("event_time", (F.col("produced_at_ms") / 1000).cast("timestamp"))
    )

    # 3) Pencere + kavşak bazında göstergeleri hesapla
    metrics = (
        parsed.withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(F.window("event_time", WINDOW_DURATION).alias("w"), F.col("tls_id"))
        .agg(
            F.count("*").alias("sample_count"),
            F.round(F.avg("queue_length"), 2).alias("avg_queue_length"),
            F.max("queue_length").alias("max_queue_length"),
            F.round(F.avg("total_waiting_time"), 2).alias("avg_waiting_time"),
            F.round(F.avg("avg_speed"), 2).alias("avg_speed"),
            F.round(F.avg("occupancy"), 2).alias("avg_occupancy"),
            F.round(F.avg("vehicle_count"), 2).alias("avg_vehicle_count"),
            F.max("sim_time").alias("sim_time_end"),
            F.max("produced_at_ms").alias("last_produced_at_ms"),
            F.max_by("program_id", "produced_at_ms").alias("program_id"),
        )
    )

    # 4) Kafka'ya yazılacak biçime getir (anahtar = kavşak, değer = JSON)
    output = metrics.select(
        F.col("tls_id").alias("key"),
        F.to_json(F.struct(
            F.unix_millis(F.col("w.start")).alias("window_start_ms"),
            F.unix_millis(F.col("w.end")).alias("window_end_ms"),
            "tls_id", "program_id", "sample_count",
            "avg_queue_length", "max_queue_length", "avg_waiting_time",
            "avg_speed", "avg_occupancy", "avg_vehicle_count",
            "sim_time_end", "last_produced_at_ms",
            F.unix_millis(F.current_timestamp()).alias("processed_at_ms"),
        )).alias("value"),
    )

    # 5) traffic-metrics topic'ine yaz
    query = (
        output.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", TOPIC_METRICS)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print(f"Spark job basladi: {TOPIC_RAW} -> {TOPIC_METRICS}, pencere={WINDOW_DURATION}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
    