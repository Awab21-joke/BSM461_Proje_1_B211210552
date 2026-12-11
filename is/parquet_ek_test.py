
# -*- coding: utf-8 -*-

import sys
import time

sys.path.insert(0, "/kit")

from araclar.ortak import s3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z2-Parquet-Ek-Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

client = s3()

HAM = "s3a://ham/satis/"
HEDEF = "s3a://islenmis/z2/satis/kodek=gzip/"


def boyut(bucket, prefix, uzanti):

    toplam = 0

    for sayfa in client.get_paginator(
        "list_objects_v2"
    ).paginate(Bucket=bucket, Prefix=prefix):

        for dosya in sayfa.get("Contents", []):

            if dosya["Key"].endswith(uzanti):
                toplam += dosya["Size"]

    return toplam


def sorgu_olc(df):

    baslangic = time.perf_counter()

    sonuc = (
        df.filter(F.col("tur") == "satis")
        .groupBy("urun_id")
        .agg(
            F.sum(
                F.col("adet") * F.col("birim_fiyat")
            ).alias("toplam_satis")
        )
        .collect()
    )

    return time.perf_counter() - baslangic


print("=" * 60)
print("Z2 - GZIP PARQUET TESTI")
print("=" * 60)

df = spark.read.json(HAM)

satir = df.count()

json_boyut = boyut(
    "ham",
    "satis/",
    ".jsonl"
)

print("JSON kayit sayisi:", satir)
print("JSON boyut bytes:", json_boyut)

print("\n1. GZIP YAZMA TESTI")

baslangic = time.perf_counter()

(
    df.write
    .mode("overwrite")
    .option("compression", "gzip")
    .parquet(HEDEF)
)

yazma = time.perf_counter() - baslangic

gzip_boyut = boyut(
    "islenmis",
    "z2/satis/kodek=gzip/",
    ".parquet"
)

print("\n2. GZIP OKUMA TESTI")

baslangic = time.perf_counter()

gzip_df = spark.read.parquet(HEDEF)

gzip_satir = gzip_df.count()

okuma = time.perf_counter() - baslangic

sorgu = sorgu_olc(gzip_df)

oran = json_boyut / gzip_boyut

tasarruf = (
    1 - gzip_boyut / json_boyut
) * 100

print("\n" + "=" * 60)
print("GZIP SONUCLARI")
print("=" * 60)

print("Satir sayisi:", gzip_satir)
print("Boyut bytes:", gzip_boyut)
print(f"Boyut: {gzip_boyut / 1024**2:.2f} MiB")
print(f"Yazma suresi: {yazma:.3f} saniye")
print(f"Okuma suresi: {okuma:.3f} saniye")
print(f"Sorgu suresi: {sorgu:.3f} saniye")
print(f"Boyut orani: {oran:.2f}x")
print(f"Alan tasarrufu: %{tasarruf:.2f}")
print("Satir kontrolu:", gzip_satir == satir)

assert gzip_satir == satir

print("\nGZIP TESTI BASARILI")
print("=" * 60)

spark.stop()

