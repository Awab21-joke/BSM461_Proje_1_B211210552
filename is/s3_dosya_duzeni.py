
# -*- coding: utf-8 -*-

import sys
import time

sys.path.insert(0, "/kit")

from araclar.ortak import s3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Z4-S3-Dosya-Duzeni"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

KAYNAK = "s3a://islenmis/temiz/satis/"
HEDEF = "s3a://islenmis/z4/satis/"

client = s3()

print("=" * 60)
print("Z4 - S3 DOSYA DUZENI")
print("=" * 60)

# 1. Temiz veriyi oku
df = (
    spark.read.parquet(KAYNAK)
    .withColumn(
        "tarih",
        F.to_date("olay_zamani")
    )
    .cache()
)

N = df.count()

print("Toplam temiz kayit:", N)

# 2. Test degerlerini belirle
test_tarih = df.agg(
    F.max("tarih")
).first()[0]

test_magaza = 7

print("Test tarihi:", test_tarih)
print("Test magazasi:", test_magaza)

# 3. S3 dosya istatistikleri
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


# 4. Sorgu testi
def sorgu_testi(veri, kosul):

    sureler = []
    sonuc = None

    for i in range(3):

        baslangic = time.perf_counter()

        sonuc = (
            veri.filter(kosul)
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

    ortalama = sum(sureler) / len(sureler)

    return ortalama, sonuc


# 5. Dosya duzenlerini olustur
duzenler = [
    ("flat", None),
    ("tarih", "tarih"),
    ("magaza", "magaza_id")
]

sonuclar = []
referans = None

for ad, anahtar in duzenler:

    print("\n" + "=" * 60)
    print("DOSYA DUZENI:", ad.upper())
    print("=" * 60)

    yol = HEDEF + ad + "/"

    baslangic = time.perf_counter()

    if anahtar is None:

        (
            df.repartition(8)
            .write
            .mode("overwrite")
            .option("compression", "zstd")
            .parquet(yol)
        )

    else:

        (
            df.repartition(8, anahtar)
            .write
            .mode("overwrite")
            .option("compression", "zstd")
            .partitionBy(anahtar)
            .parquet(yol)
        )

    yazma_suresi = (
        time.perf_counter() - baslangic
    )

    # 6. Dosya boyutlarini olc
    adet, toplam, ortalama, kucuk = (
        dosya_istatistik(
            f"z4/satis/{ad}/"
        )
    )

    print("Dosya sayisi:", adet)

    print(
        "Toplam boyut (MiB):",
        round(toplam / 1024**2, 4)
    )

    print(
        "Ortalama dosya boyutu (KiB):",
        round(ortalama / 1024, 2)
    )

    print("1 MiB altindaki dosyalar:", kucuk)

    print(
        "Yazma suresi (s):",
        round(yazma_suresi, 3)
    )

    # 7. Kaydedilen veriyi oku
    veri = spark.read.parquet(yol)

    satir = veri.count()

    print("Satir sayisi:", satir)
    print("Satir kontrolu:", satir == N)

    # 8. Tarih bazli sorgu
    tarih_sure, tarih_sonuc = sorgu_testi(
        veri,
        F.col("tarih") == F.lit(test_tarih)
    )

    print("\nTARIH SORGUSU")

    print(
        "Ortalama sorgu suresi (s):",
        round(tarih_sure, 3)
    )

    print("Sorgu sonucu:", tarih_sonuc)

    # 9. Magaza bazli sorgu
    magaza_sure, magaza_sonuc = sorgu_testi(
        veri,
        F.col("magaza_id") == test_magaza
    )

    print("\nMAGAZA SORGUSU")

    print(
        "Ortalama sorgu suresi (s):",
        round(magaza_sure, 3)
    )

    print("Sorgu sonucu:", magaza_sonuc)

    # 10. Sonuclari karsilastir
    mevcut = (tarih_sonuc, magaza_sonuc)

    if referans is None:
        referans = mevcut

    print(
        "Sorgu sonuc kontrolu:",
        mevcut == referans
    )

    sonuclar.append((
        ad,
        adet,
        round(toplam / 1024**2, 4),
        round(ortalama / 1024, 2),
        kucuk,
        round(yazma_suresi, 3),
        round(tarih_sure, 3),
        round(magaza_sure, 3)
    ))

    # 11. Partition pruning kontrolu
    print("\nTARIH SORGU PLANI")

    veri.filter(
        F.col("tarih") == F.lit(test_tarih)
    ).explain()

    print("\nMAGAZA SORGU PLANI")

    veri.filter(
        F.col("magaza_id") == test_magaza
    ).explain()


# 12. Genel karsilastirma
print("\n" + "=" * 60)
print("Z4 - GENEL KARSILASTIRMA")
print("=" * 60)

ozet = spark.createDataFrame(
    sonuclar,
    [
        "duzen",
        "dosya_sayisi",
        "boyut_MiB",
        "ortalama_KiB",
        "kucuk_dosya",
        "yazma_s",
        "tarih_sorgu_s",
        "magaza_sorgu_s"
    ]
)

ozet.show(truncate=False)

df.unpersist()

print("=" * 60)
print("Z4 TESTI TAMAMLANDI")
print("=" * 60)

spark.stop()