from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StringType, LongType,
                               IntegerType, BooleanType, TimestampType)

skema = (StructType()
         .add("id_review", StringType())
         .add("waktu", TimestampType())
         .add("parent_asin", StringType())
         .add("rating", IntegerType())
         .add("helpful_vote", LongType())
         .add("verified_purchase", BooleanType()))

spark = (SparkSession.builder.appName("UAS-Streaming-Reviews")
         .config("spark.cassandra.connection.host", "cassandra")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

mentah = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", "reviews")
          .option("startingOffsets", "earliest")
          .load())

event = (mentah.select(F.from_json(F.col("value").cast("string"), skema).alias("e"))
         .select("e.*"))

per_jam = (event.withWatermark("waktu", "2 hours")
           .groupBy(F.window("waktu", "1 hour"), "rating")
           .agg(F.count("*").alias("jumlah"),
                F.sum("helpful_vote").alias("total_helpful"))
           .select(F.col("window.start").alias("waktu_mulai"),
                   "rating", "jumlah", "total_helpful"))


def simpan_ke_cassandra(batch_df, batch_id):
    (batch_df.write.format("org.apache.spark.sql.cassandra")
     .mode("append")
     .options(keyspace="uas", table="ringkasan_per_jam")
     .save())


kueri = (per_jam.writeStream.outputMode("update")
         .foreachBatch(simpan_ke_cassandra)
         .option("checkpointLocation",
                 "hdfs://namenode:8020/user/hadoop/checkpoint/streaming")
         .start())
kueri.awaitTermination()
