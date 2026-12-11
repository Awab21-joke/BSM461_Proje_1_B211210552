

# -*- coding: utf-8 -*-

import time
import statistics

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z5-Batch-Explain")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.conf.set(
    "spark.sql.autoBroadcastJoinThreshold", "-1"
)

spark.conf.set(
    "spark.sql.adaptive.enabled", "false"
)

spark.conf.set(
    "spark.sql.shuffle.partitions", "8"
)

SATIS = "s3a://islenmis/z4/compaction/sonra/"
URUN = "s3a://ham/boyut/satis/urunler.csv"
MAGAZA = "s3a://ham/boyut/satis/magazalar.csv"

print("=" * 60)
print("Z5 - FORMATTED EXPLAIN VE JOIN TESTI")
print("=" * 60)

satis = spark.read.parquet(SATIS)

urun = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(URUN)
    .withColumn(
        "urun_id",
        F.col("urun_id").cast("long")
    )
)

magaza = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(MAGAZA)
    .withColumn(
        "magaza_id",
        F.col("magaza_id").cast("long")
    )
)

print("\n1. PUSHDOWN EXECUTION PLAN")

(
    satis.filter(
        (F.col("tur") == "satis")
        & (F.col("urun_id") == 1)
    )
    .select(
        "urun_id",
        "adet",
        "birim_fiyat"
    )
    .explain("formatted")
)

satis = satis.cache()
urun = urun.cache()
magaza = magaza.cache()

N = satis.count()

print("\n2. VERI KAYNAKLARI")

print("Satis kayitlari:", N)
print("Urun sayisi:", urun.count())
print("Magaza sayisi:", magaza.count())

assert N == 99604
assert urun.count() == 500
assert magaza.count() == 20


def sort_merge_join():

    return (
        satis.hint("merge")
        .join(
            urun.hint("merge"),
            "urun_id",
            "inner"
        )
        .hint("merge")
        .join(
            magaza.hint("merge"),
            "magaza_id",
            "inner"
        )
    )


def broadcast_join():

    return (
        satis.join(
            F.broadcast(urun),
            "urun_id",
            "inner"
        )
        .join(
            F.broadcast(magaza),
            "magaza_id",
            "inner"
        )
    )


def sorgu(fonksiyon):

    return fonksiyon().agg(
        F.count("*").alias("kayit"),
        F.count("kategori").alias("kategori"),
        F.sum("birim_maliyet").alias("maliyet"),
        F.sum("magaza_id").alias("magaza")
    )


print("\n3. SORT MERGE JOIN FORMATTED PLAN")

sorgu(sort_merge_join).explain("formatted")

print("\n4. BROADCAST JOIN FORMATTED PLAN")

sorgu(broadcast_join).explain("formatted")

print("\n5. ISINMA TURLARI")

sorgu(sort_merge_join).collect()
sorgu(broadcast_join).collect()

sureler = {
    "SortMergeJoin": [],
    "BroadcastJoin": []
}

sonuclar = {}

print("\n6. PERFORMANS TESTI")

for i in range(3):

    testler = [
        ("SortMergeJoin", sort_merge_join),
        ("BroadcastJoin", broadcast_join)
    ]

    if i % 2 == 1:
        testler.reverse()

    for ad, fonksiyon in testler:

        spark.sparkContext.setJobGroup(
            f"{ad}-{i + 1}",
            f"{ad} - Deneme {i + 1}"
        )

        baslangic = time.perf_counter()

        sonuc = sorgu(fonksiyon).collect()[0]

        sure = time.perf_counter() - baslangic

        sureler[ad].append(sure)

        sonuclar[ad] = sonuc

        print(
            f"{ad} | Deneme {i + 1}"
            f" | Sure: {sure:.3f} s"
        )

print("\n7. PERFORMANS SONUCLARI")

for ad, olcumler in sureler.items():

    print("\nJoin:", ad)

    print(
        "Olcumler:",
        [round(x, 3) for x in olcumler]
    )

    print(
        "Ortalama:",
        round(statistics.mean(olcumler), 3)
    )

    print(
        "Medyan:",
        round(statistics.median(olcumler), 3)
    )

    print(
        "Minimum:",
        round(min(olcumler), 3)
    )

    print(
        "Maksimum:",
        round(max(olcumler), 3)
    )

merge = sonuclar["SortMergeJoin"]
broadcast = sonuclar["BroadcastJoin"]

kayit_kontrol = (
    merge["kayit"]
    == broadcast["kayit"]
    == N
)

sonuc_kontrol = (
    kayit_kontrol
    and merge["kategori"] == broadcast["kategori"]
    and merge["magaza"] == broadcast["magaza"]
    and abs(
        merge["maliyet"]
        - broadcast["maliyet"]
    ) < 0.01
)

katsayi = (
    statistics.mean(sureler["SortMergeJoin"])
    / statistics.mean(sureler["BroadcastJoin"])
)

print("\n8. DOGRULUK KONTROLU")

print("Sort Merge sonucu:", merge)
print("Broadcast sonucu:", broadcast)

print("Kayit kontrolu:", kayit_kontrol)
print("Sonuc kontrolu:", sonuc_kontrol)

print(
    "Performans katsayisi:",
    round(katsayi, 3)
)

assert kayit_kontrol
assert sonuc_kontrol

print("\n" + "=" * 60)
print("Z5 EXPLAIN TESTI TAMAMLANDI")
print("=" * 60)

print("\nSPARK UI:", spark.sparkContext.uiWebUrl)

print("Spark UI ekran goruntusu icin")
print("600 saniye bekleniyor.")

sys_stdout = __import__("sys").stdout
sys_stdout.flush()

try:
    time.sleep(600)
finally:
    spark.catalog.clearCache()
    spark.stop()

