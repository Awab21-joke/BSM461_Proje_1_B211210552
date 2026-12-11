
# -*- coding: utf-8 -*-

import argparse
import boto3

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

parser = argparse.ArgumentParser()

parser.add_argument(
    "--format",
    choices=["parquet", "delta"],
    required=True
)

args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("Z7-Atomicity-Kontrol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

RUN_ID = "392fa7e59408"

PREFIX = f"z7/atomicity/{RUN_ID}/{args.format}/"

YOL = "s3a://tablolar/" + PREFIX

s3 = boto3.client(
    "s3",
    endpoint_url="http://s3:8333",
    aws_access_key_id="bsm461",
    aws_secret_access_key="bsm461-gizli",
    region_name="us-east-1"
)

print("=" * 60)
print("Z7 - ATOMICITY KESINTI SONRASI KONTROL")
print("=" * 60)

print("Run ID:", RUN_ID)
print("Format:", args.format)
print("Tablo yolu:", YOL)

print("\n1. S3 DOSYA KONTROLU")

paginator = s3.get_paginator("list_objects_v2")

dosyalar = []

for page in paginator.paginate(
    Bucket="tablolar",
    Prefix=PREFIX
):
    dosyalar.extend(page.get("Contents", []))

parquet_files = [
    x for x in dosyalar
    if x["Key"].endswith(".parquet")
]

print("Toplam nesne:", len(dosyalar))
print("Parquet dosya sayisi:", len(parquet_files))

print(
    "Toplam boyut MiB:",
    round(
        sum(x["Size"] for x in dosyalar)
        / 1024 / 1024,
        4
    )
)

for obj in dosyalar:
    print(obj["Key"], "|", obj["Size"], "bytes")

print("\n2. TABLO OKUMA KONTROLU")

try:

    df = (
        spark.read
        .format(args.format)
        .load(YOL)
    )

    sonuc = df.agg(
        F.count("*").alias("kayit"),
        F.countDistinct("id").alias("benzersiz_id"),
        F.sum("id").alias("id_toplami")
    ).first()

    print("Okuma: BASARILI")
    print("Kayit sayisi:", sonuc["kayit"])
    print("Benzersiz ID:", sonuc["benzersiz_id"])
    print("ID toplami:", sonuc["id_toplami"])

    print("\nVeri surumu dagilimi:")

    df.groupBy("veri_surumu").count().show()

    eski = df.filter(
        F.col("veri_surumu") == "ESKI"
    ).count()

    yeni = df.filter(
        F.col("veri_surumu") == "YENI"
    ).count()

    print("Eski kayit sayisi:", eski)
    print("Yeni kayit sayisi:", yeni)

    korundu = (
        sonuc["kayit"] == 100000
        and sonuc["benzersiz_id"] == 100000
        and sonuc["id_toplami"] == 4999950000
        and eski == 100000
        and yeni == 0
    )

    print("Eski tablo kontrolleri basarili:", korundu)

except Exception as e:

    print("Okuma: BASARISIZ")
    print("Hata tipi:", type(e).__name__)
    print("Hata:", str(e)[:2000])
    print("Eski tablo korunmasi: DOGRULANAMADI")

if args.format == "delta":

    print("\n3. DELTA TRANSACTION LOG")

    try:

        tablo = DeltaTable.forPath(spark, YOL)

        tablo.history().select(
            "version",
            "timestamp",
            "operation"
        ).show(truncate=False)

        version = (
            tablo.history(1)
            .select("version")
            .first()["version"]
        )

        print("Guncel Delta version:", version)
        print("Version 0 korundu:", version == 0)

    except    Exception as e:
        print("Delta log kontrolu: BASARISIZ")
        print("Hata:", str(e)[:2000])

print("\n" + "=" * 60)
print("Z7 ATOMICITY KONTROLU TAMAMLANDI")
print("=" * 60)

spark.stop()

    
        