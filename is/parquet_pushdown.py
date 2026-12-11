
# -*- coding: utf-8 -*-

import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z2-Parquet-Pushdown")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

YOL = "s3a://islenmis/z2/satis/kodek=zstd/"

spark.conf.set(
    "spark.sql.parquet.filterPushdown",
    "true"
)

df = spark.read.parquet(YOL)

print("=" * 60)
print("Z2 - PREDICATE VE PROJECTION PUSHDOWN")
print("=" * 60)

print("Spark version:", spark.version)
print("Parquet yolu:", YOL)

print("\n1. ORIJINAL TABLO")

print("Toplam sutun sayisi:", len(df.columns))
print("Sutunlar:", df.columns)
print("Toplam kayit sayisi:", df.count())

df.printSchema()

print("\n2. TAM TABLO EXECUTION PLAN")

df.explain("formatted")

print("\n3. PROJECTION PUSHDOWN")

projection = df.select(
    "urun_id",
    "adet",
    "birim_fiyat"
)

print("Secilen sutun sayisi:", len(projection.columns))
print("Secilen sutunlar:", projection.columns)

projection.explain("formatted")

print("\n4. PREDICATE PUSHDOWN")

predicate = df.filter(
    (F.col("tur") == "satis")
    & (F.col("urun_id") == 1)
    & (F.col("adet") > 0)
)

predicate.explain("formatted")

print("\n5. PUSHDOWN BIRLIKTE")

sorgu = predicate.select(
    "urun_id",
    "adet",
    "birim_fiyat"
)

sorgu.explain("formatted")

baslangic = time.perf_counter()

sonuc = sorgu.agg(
    F.count("*").alias("kayit"),
    F.sum(
        F.col("adet") * F.col("birim_fiyat")
    ).alias("toplam_satis")
).first()

sure = time.perf_counter() - baslangic

print("Filtrelenen kayit sayisi:", sonuc["kayit"])
print("Toplam satis:", sonuc["toplam_satis"])
print(f"Sorgu suresi: {sure:.3f} saniye")

print("\n6. PREDICATE PUSHDOWN KAPALI")

spark.conf.set(
    "spark.sql.parquet.filterPushdown",
    "false"
)

df2 = spark.read.parquet(YOL)

sorgu2 = (
    df2.filter(
        (F.col("tur") == "satis")
        & (F.col("urun_id") == 1)
        & (F.col("adet") > 0)
    )
    .select(
        "urun_id",
        "adet",
        "birim_fiyat"
    )
)

sorgu2.explain("formatted")

baslangic = time.perf_counter()

sonuc2 = sorgu2.agg(
    F.count("*").alias("kayit"),
    F.sum(
        F.col("adet") * F.col("birim_fiyat")
    ).alias("toplam_satis")
).first()

sure2 = time.perf_counter() - baslangic

print("Filtrelenen kayit sayisi:", sonuc2["kayit"])
print("Toplam satis:", sonuc2["toplam_satis"])
print(f"Sorgu suresi: {sure2:.3f} saniye")

kayit_kontrol = sonuc["kayit"] == sonuc2["kayit"]

tutar_kontrol = abs(
    (sonuc["toplam_satis"] or 0)
    - (sonuc2["toplam_satis"] or 0)
) < 0.01

print("\n7. SONUC KONTROLLERI")

print("Kayit kontrolu:", kayit_kontrol)
print("Tutar kontrolu:", tutar_kontrol)

assert kayit_kontrol
assert tutar_kontrol

spark.conf.set(
    "spark.sql.parquet.filterPushdown",
    "true"
)

print("=" * 60)
print("Z2 PUSHDOWN TESTI TAMAMLANDI")
print("=" * 60)

spark.stop()

