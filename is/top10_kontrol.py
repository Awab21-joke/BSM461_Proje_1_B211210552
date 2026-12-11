


# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z8-Top10-Kontrol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

YOL = (
    "s3a://islenmis/z8/top10/"
    "e9f08845b448/batch_1/"
)

print("=" * 60)
print("Z8 - TOP10 S3 CIKTI KONTROLU")
print("=" * 60)

df = spark.read.parquet(YOL)

df.orderBy("sira").show(truncate=False)

satirlar = df.orderBy("sira").collect()

beklenen_urunler = list(range(12, 2, -1))
beklenen_tutarlar = [
    float(u * 100)
    for u in beklenen_urunler
]

gercek_urunler = [
    r["urun_id"]
    for r in satirlar
]

gercek_tutarlar = [
    r["toplam_satis"]
    for r in satirlar
]

gercek_siralar = [
    r["sira"]
    for r in satirlar
]

toplam_satis = df.agg(
    F.sum("toplam_satis")
).collect()[0][0]

pencere_sayisi = df.select(
    "pencere_baslangic",
    "pencere_bitis"
).distinct().count()

print("Kayit sayisi:", len(satirlar))
print("Pencere sayisi:", pencere_sayisi)
print("Beklenen urunler:", beklenen_urunler)
print("Gercek urunler:", gercek_urunler)
print("Top10 satis toplami:", toplam_satis)

assert len(satirlar) == 10
assert pencere_sayisi == 1
assert gercek_urunler == beklenen_urunler
assert gercek_tutarlar == beklenen_tutarlar
assert gercek_siralar == list(range(1, 11))
assert toplam_satis == 7500.0

assert df.filter(
    F.col("urun_id").isin(1, 2)
).count() == 0

assert df.filter(
    F.col("olay_sayisi") == 1
).count() == 10

print("Top10 kayit kontrolu: BASARILI")
print("Urun siralama kontrolu: BASARILI")
print("Satis tutari kontrolu: BASARILI")
print("Pencere kontrolu: BASARILI")
print("S3 cikti kontrolu: BASARILI")

print("=" * 60)

spark.stop()

