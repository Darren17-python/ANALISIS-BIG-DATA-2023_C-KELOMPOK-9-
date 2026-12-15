from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               DoubleType, LongType, BooleanType)

HDFS = "hdfs://namenode:8020/user/hadoop"

spark = (SparkSession.builder.appName("UAS-VideoGames-Batch")
         .config("spark.sql.shuffle.partitions", "16")
         .getOrCreate())

# 1. Baca data mentah dengan skema manual (kolom images tidak dibaca)
skema = StructType([
    StructField("rating", DoubleType()),
    StructField("title", StringType()),
    StructField("text", StringType()),
    StructField("asin", StringType()),
    StructField("parent_asin", StringType()),
    StructField("user_id", StringType()),
    StructField("timestamp", LongType()),
    StructField("helpful_vote", LongType()),
    StructField("verified_purchase", BooleanType()),
])
df = spark.read.schema(skema).json(f"{HDFS}/raw/Video_Games.jsonl")
print("Jumlah baris mentah:", df.count())

# 2. Pembersihan data
bersih = (df
    .dropna(subset=["rating", "timestamp", "parent_asin", "user_id"])
    .filter((F.col("rating") >= 1) & (F.col("rating") <= 5))
    .withColumn("waktu", F.timestamp_seconds((F.col("timestamp") / 1000).cast("long")))
    .withColumn("tahun", F.year("waktu"))
    .withColumn("bulan", F.month("waktu"))
    .filter(F.col("tahun").between(1996, 2023))
    .withColumn("helpful_vote", F.coalesce(F.col("helpful_vote"), F.lit(0)))
    .filter(F.col("helpful_vote") >= 0)
    .withColumn("verified_purchase", F.coalesce(F.col("verified_purchase"), F.lit(False)))
    .withColumn("panjang_review", F.length(F.coalesce(F.col("text"), F.lit(""))))
    .withColumn("user_hash", F.sha2(F.col("user_id"), 256))
    .drop("user_id", "timestamp")
    .dropDuplicates(["user_hash", "parent_asin", "waktu"]))

bersih.write.mode("overwrite").parquet(f"{HDFS}/clean/reviews_bersih")

# Baca ulang dari Parquet agar analisis tidak mengulang pembersihan
bersih = spark.read.parquet(f"{HDFS}/clean/reviews_bersih")
print("Jumlah baris setelah pembersihan:", bersih.count())
bersih.printSchema()
bersih.createOrReplaceTempView("reviews")

def simpan(hasil, nama):
    hasil.write.mode("overwrite").parquet(f"{HDFS}/output/{nama}")
    (hasil.coalesce(1).write.mode("overwrite")
        .option("header", True).csv(f"{HDFS}/output/{nama}_csv"))

# Analisis 1 (DataFrame): tren jumlah review dan rata-rata rating per bulan
tren = (bersih.groupBy("tahun", "bulan")
        .agg(F.count("*").alias("jumlah_review"),
             F.round(F.avg("rating"), 3).alias("rata_rating"))
        .orderBy("tahun", "bulan"))
tren.show(12)
simpan(tren, "tren_bulanan")

# Analisis 2 (Spark SQL): verified purchase vs non-verified
verified = spark.sql("""
    SELECT verified_purchase,
           COUNT(*) AS jumlah_review,
           ROUND(AVG(rating), 3) AS rata_rating,
           ROUND(AVG(helpful_vote), 3) AS rata_helpful
    FROM reviews
    GROUP BY verified_purchase
""")
verified.show()
simpan(verified, "verified_vs_non")

# Analisis 3 (Spark SQL): 10 produk dengan review terbanyak
top_produk = spark.sql("""
    SELECT parent_asin,
           COUNT(*) AS jumlah_review,
           ROUND(AVG(rating), 3) AS rata_rating,
           SUM(helpful_vote) AS total_helpful
    FROM reviews
    GROUP BY parent_asin
    ORDER BY jumlah_review DESC
    LIMIT 10
""")
top_produk.show(truncate=False)
simpan(top_produk, "produk_teratas")

# Analisis 4 (DataFrame): panjang review dan helpful vote per rating
panjang = (bersih.groupBy("rating")
           .agg(F.count("*").alias("jumlah_review"),
                F.round(F.avg("panjang_review"), 1).alias("rata_panjang"),
                F.round(F.avg("helpful_vote"), 3).alias("rata_helpful"))
           .orderBy("rating"))
panjang.show()
simpan(panjang, "panjang_per_rating")

spark.stop()
