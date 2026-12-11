# -*- coding: utf-8 -*-

import sys
import time

sys.path.insert(0, "/kit")

from araclar.ortak import s3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Z2-Parquet-Karsilastirma"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

client = s3()

HAM = "s3a://ham/satis/"
HEDEF = "s3a://islenmis/z2/satis/"


# S3 dosya boyutunu hesapla
def boyut(bucket, prefix, uzanti):
    toplam = 0

    for sayfa in client.get_paginator(
        "list_objects_v2"
    ).paginate(Bucket=bucket, Prefix=prefix):

        for dosya in sayfa.get("Contents", []):
            if dosya["Key"].endswith(uzanti):
                toplam += dosya["Size"]

    return toplam


# Sorgu performansini olc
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
print("Z2 - JSON VE PARQUET KARSILASTIRMASI")
print("=" * 60)

# JSON verisini oku
baslangic = time.perf_counter()

df = spark.read.json(HAM)

satir = df.count()

json_okuma = time.perf_counter() - baslangic

json_boyut = boyut("ham", "satis/", ".jsonl")

json_sorgu = sorgu_olc(df)

print("\nJSON SONUCLARI")
print("Satir sayisi:", satir)
print(f"Boyut: {json_boyut / 1024**2:.2f} MiB")
print(f"Okuma suresi: {json_okuma:.3f} saniye")
print(f"Sorgu suresi: {json_sorgu:.3f} saniye")

# Parquet codec karsilastirmasi
for codec in ["uncompressed", "snappy", "zstd"]:

    hedef = f"{HEDEF}kodek={codec}/"

    print("\n" + "-" * 60)
    print("PARQUET CODEC:", codec)

    # Yazma suresi
    baslangic = time.perf_counter()

    (
        df.write
        .mode("overwrite")
        .option("compression", codec)
        .parquet(hedef)
    )

    yazma = time.perf_counter() - baslangic

    # Dosya boyutu
    parquet_boyut = boyut(
        "islenmis",
        f"z2/satis/kodek={codec}/",
        ".parquet"
    )

    # Okuma suresi
    baslangic = time.perf_counter()

    parquet_df = spark.read.parquet(hedef)

    parquet_satir = parquet_df.count()

    okuma = time.perf_counter() - baslangic

    # Sorgu suresi
    sorgu = sorgu_olc(parquet_df)

    # Sikistirma orani
    oran = json_boyut / parquet_boyut

    tasarruf = (
        1 - parquet_boyut / json_boyut
    ) * 100

    print("Satir sayisi:", parquet_satir)
    print(f"Boyut: {parquet_boyut / 1024**2:.2f} MiB")
    print(f"Yazma suresi: {yazma:.3f} saniye")
    print(f"Okuma suresi: {okuma:.3f} saniye")
    print(f"Sorgu suresi: {sorgu:.3f} saniye")
    print(f"Boyut orani: {oran:.2f}x")
    print(f"Alan tasarrufu: %{tasarruf:.2f}")
    print("Satir kontrolu:", parquet_satir == satir)

print("\n" + "=" * 60)
print("Z2 TESTI TAMAMLANDI")
print("=" * 60)

spark.stop()