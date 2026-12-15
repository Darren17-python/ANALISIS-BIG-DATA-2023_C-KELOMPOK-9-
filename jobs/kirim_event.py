"""Mengirim event review ke Kafka (replay dari data bersih di HDFS).

Cara kerja: data bersih dibaca dari Parquet, dipilih berdasarkan rentang tanggal,
lalu dikirim ke topic Kafka per minggu dengan jeda, sehingga event terlihat mengalir.
Isi event tidak memuat teks review dan tidak memuat user_id.

Contoh:
  spark-submit ... /opt/jobs/kirim_event.py 2020-01-01 2020-05-01 10
Argumen berurutan: tanggal_mulai, tanggal_akhir (tidak ikut dikirim), jeda_detik antar minggu.
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
BOOTSTRAP = "kafka:9092"
TOPIK = "review_events"
MINIMAL_EVENT = 100_000

KOLOM_EVENT = ["id_event", "waktu", "parent_asin", "rating",
               "helpful_vote", "verified_purchase", "panjang_review"]


def bangun_event(bersih, mulai, akhir):
    """Memilih rentang waktu dan membentuk kolom event dari data bersih."""
    return (bersih
            .filter((F.col("waktu") >= F.lit(mulai).cast("timestamp"))
                    & (F.col("waktu") < F.lit(akhir).cast("timestamp")))
            .select(
                F.sha2(F.concat_ws("|", F.col("user_hash"), F.col("parent_asin"),
                                   F.col("waktu").cast("string")), 256).alias("id_event"),
                "waktu", "parent_asin", "rating", "helpful_vote",
                "verified_purchase", "panjang_review")
            .withColumn("minggu", F.date_trunc("week", F.col("waktu"))))


def ke_pesan_kafka(df):
    """Mengubah event menjadi pasangan key dan value (JSON) untuk Kafka."""
    return df.select(
        F.col("id_event").alias("key"),
        F.to_json(F.struct(*KOLOM_EVENT)).alias("value"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mulai", nargs="?", default="2020-01-01")
    parser.add_argument("akhir", nargs="?", default="2020-05-01")
    parser.add_argument("jeda", nargs="?", type=int, default=10)
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("UAS-Kirim-Event")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    bersih = spark.read.parquet(f"{HDFS}/clean/reviews_bersih")
    event = bangun_event(bersih, args.mulai, args.akhir).cache()

    total = event.count()
    print(f"Event yang akan dikirim: {total:,}")
    if total < MINIMAL_EVENT:
        print(f"Kurang dari {MINIMAL_EVENT:,} event. Perlebar rentang tanggal lalu ulangi.")
        sys.exit(1)

    daftar_minggu = [r["minggu"] for r in
                     event.select("minggu").distinct().orderBy("minggu").collect()]
    print(f"Jumlah minggu yang dikirim bertahap: {len(daftar_minggu)}")

    for i, minggu in enumerate(daftar_minggu, start=1):
        bagian = event.filter(F.col("minggu") == minggu)
        jumlah = bagian.count()
        (ke_pesan_kafka(bagian).write.format("kafka")
         .option("kafka.bootstrap.servers", BOOTSTRAP)
         .option("topic", TOPIK)
         .save())
        print(f"[{i}/{len(daftar_minggu)}] minggu {minggu:%Y-%m-%d}: {jumlah:,} event terkirim")
        if i < len(daftar_minggu):
            time.sleep(args.jeda)

    di_kafka = (spark.read.format("kafka")
                .option("kafka.bootstrap.servers", BOOTSTRAP)
                .option("subscribe", TOPIK)
                .option("startingOffsets", "earliest")
                .option("endingOffsets", "latest")
                .load().count())
    print(f"Jumlah event di topic {TOPIK}: {di_kafka:,}")
    spark.stop()


if __name__ == "__main__":
    main()
