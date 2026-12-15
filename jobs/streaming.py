"""Spark Structured Streaming: Kafka -> agregasi per hari -> Cassandra.

Event dibaca dari topic review_events, dideduplikasi, dihitung per jendela 1 hari
dan status pembelian, lalu ringkasannya disimpan ke tabel Cassandra
uas.ringkasan_review_harian. Cassandra menimpa baris dengan kunci yang sama, sehingga
ringkasan yang terus diperbarui tidak menimbulkan duplikat.
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType, TimestampType)

BOOTSTRAP = "kafka:9092"
TOPIK = "review_events"
CHECKPOINT = "hdfs://namenode:8020/user/hadoop/checkpoint/streaming"
KEYSPACE = "uas"
TABEL = "ringkasan_review_harian"

SKEMA = StructType([
    StructField("id_event", StringType()),
    StructField("waktu", TimestampType()),
    StructField("parent_asin", StringType()),
    StructField("rating", DoubleType()),
    StructField("helpful_vote", LongType()),
    StructField("verified_purchase", BooleanType()),
    StructField("panjang_review", IntegerType()),
])

# Data dikirim per minggu, jadi watermark dibuat lebih panjang dari 1 minggu
# agar event dalam minggu yang sama tidak dianggap terlambat.
WATERMARK = "10 days"


def parse_event(mentah):
    """Mengubah value Kafka (JSON) menjadi kolom, lalu membuang duplikat."""
    return (mentah
            .select(F.from_json(F.col("value").cast("string"), SKEMA).alias("e"))
            .select("e.*")
            .filter(F.col("waktu").isNotNull())
            .withWatermark("waktu", WATERMARK)
            .dropDuplicates(["id_event", "waktu"]))


def ringkas_per_hari(event):
    """Agregasi berbasis jendela waktu 1 hari dan status pembelian."""
    return (event
            .withColumn("status_pembelian",
                        F.when(F.col("verified_purchase"), "terverifikasi")
                        .otherwise("tidak terverifikasi"))
            .groupBy(F.window("waktu", "1 day").alias("jendela"), "status_pembelian")
            .agg(F.count("*").alias("jumlah_review"),
                 F.round(F.avg("rating"), 4).alias("rata_rating"),
                 F.sum("helpful_vote").alias("total_helpful"))
            .select(F.date_format(F.col("jendela.start"), "yyyy-MM").alias("bulan"),
                    "status_pembelian",
                    F.col("jendela.start").alias("hari"),
                    "jumlah_review", "rata_rating", "total_helpful"))


def simpan_ke_cassandra(batch_df, batch_id):
    batch_df.persist()
    (batch_df.write.format("org.apache.spark.sql.cassandra")
     .mode("append")
     .options(keyspace=KEYSPACE, table=TABEL)
     .save())
    print(f"Micro-batch {batch_id}: {batch_df.count()} baris diperbarui di Cassandra")
    batch_df.unpersist()


def main():
    spark = (SparkSession.builder.appName("UAS-Streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.cassandra.connection.host", "cassandra")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    mentah = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", BOOTSTRAP)
              .option("subscribe", TOPIK)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 20000)
              .load())

    kueri = (ringkas_per_hari(parse_event(mentah)).writeStream
             .outputMode("update")
             .foreachBatch(simpan_ke_cassandra)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime="5 seconds")
             .start())
    kueri.awaitTermination()


if __name__ == "__main__":
    main()
