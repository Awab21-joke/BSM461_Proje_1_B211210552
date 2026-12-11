
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from uuid import uuid4

spark = (
    SparkSession.builder
    .appName("Z7-Atomicity-Hazirlik")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "8")

RUN_ID = uuid4().hex[:12]

BASE = f"s3a://tablolar/z7/atomicity/{RUN_ID}/"

PARQUET = BASE + "parquet/"
DELTA = BASE + "delta/"

N = 100000

print("=" * 60)
print("Z7 - ATOMICITY DENEYI HAZIRLIK")
print("=" * 60)

print("Run ID:", RUN_ID)
print("Parquet yolu:", PARQUET)
print("Delta yolu:", DELTA)

df = (
    spark.range(0, N)
    .withColumn("urun_id", (F.col("id") % 500) + 1)
    .withColumn("magaza_id", (F.col("id") % 20) + 1)
    .withColumn("adet", (F.col("id") % 10) + 1)
    .withColumn("birim_fiyat", F.lit(100.0))
    .withColumn("veri_surumu", F.lit("ESKI"))
    .repartition(8)
)

print("\n1. PARQUET TABLOSU OLUSTURULUYOR")

(
    df.write
    .format("parquet")
    .mode("errorifexists")
    .save(PARQUET)
)

print("\n2. DELTA TABLOSU OLUSTURULUYOR")

(
    df.write
    .format("delta")
    .mode("errorifexists")
    .save(DELTA)
)

print("\n3. BASLANGIC KONTROLU")

parquet_df = spark.read.parquet(PARQUET)

delta_df = (
    spark.read
    .format("delta")
    .load(DELTA)
)

parquet_count = parquet_df.count()
delta_count = delta_df.count()

version = (
    DeltaTable.forPath(spark, DELTA)
    .history(1)
    .select("version")
    .first()["version"]
)

parquet_sum = parquet_df.agg(F.sum("id")).first()[0]
delta_sum = delta_df.agg(F.sum("id")).first()[0]

expected_sum = N * (N - 1) // 2

print("Parquet kayit sayisi:", parquet_count)
print("Delta kayit sayisi:", delta_count)
print("Delta version:", version)

print("Parquet ID toplami:", parquet_sum)
print("Delta ID toplami:", delta_sum)
print("Beklenen ID toplami:", expected_sum)

assert parquet_count == N
assert delta_count == N
assert version == 0
assert parquet_sum == expected_sum
assert delta_sum == expected_sum

print("\nParquet veri surumu:")
parquet_df.groupBy("veri_surumu").count().show()

print("\nDelta veri surumu:")
delta_df.groupBy("veri_surumu").count().show()

print("=" * 60)
print("RUN ID:", RUN_ID)
print("PARQUET:", PARQUET)
print("DELTA:", DELTA)
print("BASLANGIC KAYIT SAYISI:", N)
print("BASLANGIC DELTA VERSION:", version)
print("TUM KONTROLLER: BASARILI")
print("ATOMICITY HAZIRLIK TAMAMLANDI")
print("=" * 60)

spark.stop()

