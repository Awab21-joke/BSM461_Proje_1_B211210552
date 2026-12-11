
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z8-Stok-Alarm-Kontrol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

YOL = (
    "s3a://islenmis/z8/stok_alarm/"
    "1e95708c457f/alarm_1/"
)

print("=" * 60)
print("Z8 - STOK ALARM CIKTI KONTROLU")
print("=" * 60)

df = spark.read.parquet(YOL)

df.select(
    "urun_id",
    "baslangic_stok",
    "toplam_degisim",
    "guncel_stok",
    "kritik_stok",
    "alarm_gecikme_s",
    "olay_gecikme_s"
).orderBy("urun_id").show(
    truncate=False
)

sonuc = df.agg(

    F.count("*").alias("alarm_sayisi"),

    F.countDistinct(
        "urun_id"
    ).alias("urun_sayisi"),

    F.round(
        F.avg("alarm_gecikme_s"), 3
    ).alias("ortalama_gecikme_s"),

    F.max(
        "alarm_gecikme_s"
    ).alias("maksimum_gecikme_s"),

    F.max(
        "olay_gecikme_s"
    ).alias("maksimum_olay_gecikme_s"),

    F.sum(
        F.when(
            F.col("alarm_gecikme_s") > 120,
            1
        ).otherwise(0)
    ).alias("sla_asimi")

).collect()[0]

for ad, deger in sonuc.asDict().items():
    print(ad, ":", deger)

assert sonuc["alarm_sayisi"] == 3
assert sonuc["urun_sayisi"] == 3

assert (
    df.filter(
        F.col("guncel_stok") == 5
    ).count() == 3
)

assert (
    df.filter(
        F.col("kritik_stok") == True
    ).count() == 3
)

assert sonuc["sla_asimi"] == 0

assert sonuc["maksimum_gecikme_s"] <= 120

assert sonuc["maksimum_olay_gecikme_s"] <= 120

print("Stok hesaplama kontrolu: BASARILI")
print("Alarm sayisi kontrolu: BASARILI")
print("Olculen alarm SLA kontrolu: BASARILI")
print("S3 cikti kontrolu: BASARILI")

print("=" * 60)

spark.stop()
