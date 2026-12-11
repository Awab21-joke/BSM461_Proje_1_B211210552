
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z10-Veri-Kalitesi")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

HAM = "s3a://ham/satis/"
TEMIZ = "s3a://islenmis/temiz/satis/"
KIRLI = "s3a://islenmis/kalite/kirli/satis/"

df = (
    spark.read.json(HAM)
    .withColumn(
        "olay_zamani",
        F.to_timestamp("olay_zamani")
    )
    .cache()
)

toplam = df.count()

print("=" * 65)
print("Z10 - VERI KALITESI ANALIZI")
print("=" * 65)
print("Toplam ham kayit:", toplam)

# 1. Null deger analizi

sutunlar = [
    "olay_zamani",
    "siparis_id",
    "magaza_id",
    "urun_id",
    "adet",
    "birim_fiyat",
    "tur"
]

print("\n1. NULL DEGER ANALIZI")

null_sonuclari = df.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in sutunlar
]).first().asDict()

for alan, sayi in null_sonuclari.items():
    print(
        f"{alan}: {sayi} "
        f"(%{sayi / toplam * 100:.4f})"
    )

# 2. Veri kalitesi kurallari

kurallar = {
    "Gecersiz olay zamani":
        F.col("olay_zamani").isNotNull(),

    "Eksik siparis ID":
        F.col("siparis_id").isNotNull(),

    "Gecersiz magaza ID":
        F.col("magaza_id").between(1, 20),

    "Gecersiz urun ID":
        F.col("urun_id").between(1, 500),

    "Gecersiz adet":
        F.col("adet") > 0,

    "Gecersiz birim fiyat":
        (F.col("birim_fiyat") > 0) &
        (~F.isnan("birim_fiyat")),

    "Gecersiz olay turu":
        F.col("tur").isin(
            "satis", "iade", "stok_girisi"
        )
}

gecerli = F.lit(True)
hata_kosullari = []

print("\n2. HATA TURLERINE GORE ANALIZ")

for ad, kural in kurallar.items():

    kural = F.coalesce(kural, F.lit(False))
    hata = ~kural

    hata_kosullari.append(hata)
    gecerli = gecerli & kural

    sayi = df.filter(hata).count()

    print(
        f"{ad}: {sayi} "
        f"(%{sayi / toplam * 100:.4f})"
    )

# 3. Coklu hata analizi

hata_sayisi = F.lit(0)

for kosul in hata_kosullari:
    hata_sayisi = hata_sayisi + F.when(
        kosul, 1
    ).otherwise(0)

coklu_hata = df.filter(hata_sayisi > 1).count()

print("\n3. COKLU HATA KONTROLU")
print("Birden fazla hatali kayit:", coklu_hata)

# 4. Kirli veri ve tekrar analizi

gecerli_df = df.filter(gecerli).cache()
kirli_df = df.filter(~gecerli)

gecerli_sayi = gecerli_df.count()
kirli_sayi = kirli_df.count()

benzersiz_df = gecerli_df.dropDuplicates().cache()

benzersiz_sayi = benzersiz_df.count()
tekrar_sayi = gecerli_sayi - benzersiz_sayi

print("\n4. GENEL KALITE SONUCLARI")

sonuclar = [
    ("Ham kayit", toplam),
    ("Kirli kayit", kirli_sayi),
    ("Gecerli kayit", gecerli_sayi),
    ("Tekrarli kayit", tekrar_sayi),
    ("Temiz benzersiz kayit", benzersiz_sayi)
]

for ad, sayi in sonuclar:
    print(
        f"{ad}: {sayi} "
        f"(%{sayi / toplam * 100:.4f})"
    )

# 5. S3 sonuc dogrulama

kayitli_temiz = spark.read.parquet(TEMIZ)
kayitli_kirli = spark.read.parquet(KIRLI)

s3_temiz_sayi = kayitli_temiz.count()
s3_kirli_sayi = kayitli_kirli.count()

print("\n5. S3 SONUC DOGRULAMA")

print("S3 temiz kayit:", s3_temiz_sayi)
print("S3 kirli kayit:", s3_kirli_sayi)

print(
    "Temiz kayit kontrolu:",
    s3_temiz_sayi == benzersiz_sayi
)

print(
    "Kirli kayit kontrolu:",
    s3_kirli_sayi == kirli_sayi
)

print(
    "Toplam kayit dengesi:",
    toplam == (
        kirli_sayi +
        tekrar_sayi +
        benzersiz_sayi
    )
)

# 6. Olay turlerinin dagilimi

print("\n6. TEMIZ VERI OLAY DAGILIMI")

benzersiz_df.groupBy("tur").count().show()

# 7. Uygulanan cozumler

print("\n7. UYGULANAN COZUMLER")

print("Kirli kayitlar ayri Parquet alaninda saklandi.")
print("Gecerli tekrarli kayitlar kaldirildi.")
print("Temiz veriler ZSTD Parquet olarak saklandi.")
print("Bu analiz mevcut verileri degistirmedi.")

print("=" * 65)
print("Z10 VERI KALITESI ANALIZI TAMAMLANDI")
print("=" * 65)

df.unpersist()
gecerli_df.unpersist()
benzersiz_df.unpersist()

spark.stop()

