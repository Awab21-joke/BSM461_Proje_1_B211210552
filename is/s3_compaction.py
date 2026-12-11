# -*- coding: utf-8 -*-

import sys
import time

sys.path.insert(0, "/kit")

from araclar.ortak import s3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Z4-S3-Compaction"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

client = s3()

KAYNAK = "s3a://islenmis/z4/satis/tarih/"

KUCUK = (
    "s3a://islenmis/z4/compaction/once/"
)

BIRLESIK = (
    "s3a://islenmis/z4/compaction/sonra/"
)

print("=" * 60)
print("Z4 - SMALL FILES VE COMPACTION")
print("=" * 60)


# 1. Dosya istatistikleri
def dosya_istatistik(prefix):

    paginator = client.get_paginator(
        "list_objects_v2"
    )

    boyutlar = []

    for page in paginator.paginate(
        Bucket="islenmis",
        Prefix=prefix
    ):
        for obj in page.get("Contents", []):

            if obj["Key"].endswith(".parquet"):
                boyutlar.append(obj["Size"])

    adet = len(boyutlar)
    toplam = sum(boyutlar)

    ortalama = toplam / adet if adet else 0

    kucuk = sum(
        1 for b in boyutlar
        if b < 1024 * 1024
    )

    return adet, toplam, ortalama, kucuk


# 2. Temiz veriyi oku
df = spark.read.parquet(KAYNAK).cache()

N = df.count()

print("Toplam kayit:", N)

print(
    "Tarih sayisi:",
    df.select("tarih").distinct().count()
)


# 3. Kucuk dosya problemini simule et
print("\nKUCUK DOSYALAR OLUSTURULUYOR")

baslangic = time.perf_counter()

(
    df.repartition(8)
    .write
    .mode("overwrite")
    .option("compression", "zstd")
    .option("maxRecordsPerFile", 1000)
    .partitionBy("tarih")
    .parquet(KUCUK)
)

ilk_yazma = time.perf_counter() - baslangic

once = dosya_istatistik(
    "z4/compaction/once/"
)

print("\nCOMPACTION ONCESI")

print("Dosya sayisi:", once[0])

print(
    "Toplam boyut (MiB):",
    round(once[1] / 1024**2, 4)
)

print(
    "Ortalama dosya boyutu (KiB):",
    round(once[2] / 1024, 2)
)

print("Kucuk dosya sayisi:", once[3])

print(
    "Yazma suresi (s):",
    round(ilk_yazma, 3)
)


# 4. Kucuk dosyalari oku
kucuk_df = spark.read.parquet(KUCUK)

once_satir = kucuk_df.count()


# 5. Compaction uygula
print("\nCOMPACTION BASLADI")

baslangic = time.perf_counter()

(
    kucuk_df.repartition(8, "tarih")
    .write
    .mode("overwrite")
    .option("compression", "zstd")
    .partitionBy("tarih")
    .parquet(BIRLESIK)
)

compaction_suresi = (
    time.perf_counter() - baslangic
)

sonra = dosya_istatistik(
    "z4/compaction/sonra/"
)

print("\nCOMPACTION SONRASI")

print("Dosya sayisi:", sonra[0])

print(
    "Toplam boyut (MiB):",
    round(sonra[1] / 1024**2, 4)
)

print(
    "Ortalama dosya boyutu (KiB):",
    round(sonra[2] / 1024, 2)
)

print("Kucuk dosya sayisi:", sonra[3])

print(
    "Compaction suresi (s):",
    round(compaction_suresi, 3)
)


# 6. Veri kaybi kontrolu
birlesik_df = spark.read.parquet(BIRLESIK)

sonra_satir = birlesik_df.count()

sutunlar = df.columns

a = kucuk_df.select(*sutunlar)
b = birlesik_df.select(*sutunlar)

ayni_icerik = (
    a.exceptAll(b).count() == 0
    and b.exceptAll(a).count() == 0
)

kaynak = df.select(*sutunlar)

kaynak_kontrolu = (
    kaynak.exceptAll(b).count() == 0
    and b.exceptAll(kaynak).count() == 0
)

print("\nVERI BUTUNLUGU")

print("Kaynak kayit:", N)
print("Onceki kayit:", once_satir)
print("Sonraki kayit:", sonra_satir)

print(
    "Satir kontrolu:",
    N == once_satir == sonra_satir
)

print("Ayni icerik:", ayni_icerik)
print("Kaynak icerik kontrolu:", kaynak_kontrolu)


# 7. Dosya azalma orani
azalma = (
    (once[0] - sonra[0]) / once[0] * 100
)

print(
    f"\nDosya sayisi azalmasi: %{azalma:.2f}"
)

print(
    "Dosya boyutu artis katsayisi:",
    round(sonra[2] / once[2], 2)
)


# 8. Sorgu performansi
test_tarih = df.agg(
    F.max("tarih")
).first()[0]

def sorgu_testi(veri):

    sureler = []
    sonuc = None

    for i in range(3):

        baslangic = time.perf_counter()

        sonuc = (
            veri.filter(
                F.col("tarih") == F.lit(test_tarih)
            )
            .filter(F.col("tur") == "satis")
            .agg(
                F.count("*").alias("satis_sayisi"),
                F.round(
                    F.sum(
                        F.col("adet") *
                        F.col("birim_fiyat")
                    ), 2
                ).alias("satis_tutari")
            )
            .collect()[0]
        )

        sureler.append(
            time.perf_counter() - baslangic
        )

    return sum(sureler) / len(sureler), sonuc


once_sure, once_sonuc = sorgu_testi(kucuk_df)

sonra_sure, sonra_sonuc = sorgu_testi(
    birlesik_df
)

print("\nSORGU PERFORMANSI")

print("Test tarihi:", test_tarih)

print(
    "Compaction oncesi (s):",
    round(once_sure, 3)
)

print(
    "Compaction sonrasi (s):",
    round(sonra_sure, 3)
)

print("Onceki sonuc:", once_sonuc)
print("Sonraki sonuc:", sonra_sonuc)

print(
    "Sorgu sonuc kontrolu:",
    once_sonuc == sonra_sonuc
)


# 9. Genel karsilastirma
print("\nGENEL KARSILASTIRMA")

ozet = spark.createDataFrame(
    [
        (
            "once",
            once[0],
            round(once[1] / 1024**2, 4),
            round(once[2] / 1024, 2),
            once[3],
            once_satir,
            round(once_sure, 3)
        ),
        (
            "sonra",
            sonra[0],
            round(sonra[1] / 1024**2, 4),
            round(sonra[2] / 1024, 2),
            sonra[3],
            sonra_satir,
            round(sonra_sure, 3)
        )
    ],
    [
        "durum",
        "dosya_sayisi",
        "boyut_MiB",
        "ortalama_KiB",
        "kucuk_dosya",
        "kayit_sayisi",
        "sorgu_s"
    ]
)

ozet.show(truncate=False)

df.unpersist()

print("=" * 60)
print("Z4 COMPACTION TESTI TAMAMLANDI")
print("=" * 60)

spark.stop()