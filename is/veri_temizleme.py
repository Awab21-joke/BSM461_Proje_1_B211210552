# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Veri-Temizleme-Idempotency"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

HAM = "s3a://ham/satis/"
HEDEF = "s3a://islenmis/temiz/satis/"
KIRLI = "s3a://islenmis/kalite/kirli/satis/"

print("=" * 60)
print("VERI TEMIZLEME VE IDEMPOTENCY")
print("=" * 60)

# 1. Ham veriyi oku
df = (
    spark.read.json(HAM)
    .withColumn(
        "olay_zamani",
        F.to_timestamp("olay_zamani")
    )
    .cache()
)

toplam = df.count()

print("Toplam ham kayit:", toplam)

# 2. Null kontrolu
print("\nNULL KONTROLU")

sutunlar = [
    "olay_zamani",
    "siparis_id",
    "magaza_id",
    "urun_id",
    "adet",
    "birim_fiyat",
    "tur"
]

df.select([
    F.sum(
        F.when(F.col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in sutunlar
]).show(truncate=False)

# 3. Veri kalitesi kurallari
gecerli = (
    F.col("olay_zamani").isNotNull() &
    F.col("siparis_id").isNotNull() &
    F.col("magaza_id").between(1, 20) &
    F.col("urun_id").between(1, 500) &
    (F.col("adet") > 0) &
    (F.col("birim_fiyat") > 0) &
    (~F.isnan("birim_fiyat")) &
    F.col("tur").isin(
        "satis", "iade", "stok_girisi"
    )
)

gecerli = F.coalesce(gecerli, F.lit(False))

# 4. Gecerli ve kirli verileri ayir
temiz = df.filter(gecerli).cache()
kirli = df.filter(~gecerli)

temiz_sayi = temiz.count()
kirli_sayi = kirli.count()

print("\nVERI KALITESI")
print("Gecerli kayit:", temiz_sayi)
print("Kirli kayit:", kirli_sayi)

# 5. Tekrarli kayitlari kaldir
benzersiz = temiz.dropDuplicates().cache()

son_sayi = benzersiz.count()
tekrar_sayi = temiz_sayi - son_sayi

print("\nTEKRAR KONTROLU")
print("Tekrarli kayit:", tekrar_sayi)
print("Benzersiz temiz kayit:", son_sayi)

# 6. Veri kalitesi oranlari
kirli_oran = kirli_sayi / toplam * 100
tekrar_oran = tekrar_sayi / toplam * 100
kalite_oran = son_sayi / toplam * 100

print("\nKALITE ORANLARI")
print(f"Kirli veri orani: %{kirli_oran:.4f}")
print(f"Tekrar orani: %{tekrar_oran:.4f}")
print(f"Temiz benzersiz veri: %{kalite_oran:.4f}")

# 7. Temiz veriyi kaydet
(
    benzersiz.write
    .mode("overwrite")
    .option("compression", "zstd")
    .parquet(HEDEF)
)

# 8. Kirli veriyi ayri sakla
(
    kirli.write
    .mode("overwrite")
    .option("compression", "zstd")
    .parquet(KIRLI)
)

# 9. Kaydedilen veriyi kontrol et
kaydedilen = spark.read.parquet(HEDEF)

kayit_sayi = kaydedilen.count()

print("\nS3 KAYIT KONTROLU")
print("Kaydedilen kayit:", kayit_sayi)
print("Satir kontrolu:", kayit_sayi == son_sayi)

print(
    "Toplam veri kontrolu:",
    toplam == kirli_sayi + tekrar_sayi + son_sayi
)

# 10. Ikinci yazma testi
(
    benzersiz.write
    .mode("overwrite")
    .option("compression", "zstd")
    .parquet(HEDEF)
)

ikinci = spark.read.parquet(HEDEF)

ikinci_sayi = ikinci.count()

ayni_icerik = (
    benzersiz.exceptAll(ikinci).count() == 0
    and ikinci.exceptAll(benzersiz).count() == 0
)

print("\nIDEMPOTENCY TESTI")
print("Ilk yazma:", kayit_sayi)
print("Ikinci yazma:", ikinci_sayi)
print("Ayni icerik:", ayni_icerik)

print(
    "Idempotency kontrolu:",
    kayit_sayi == ikinci_sayi and ayni_icerik
)

df.unpersist()
temiz.unpersist()
benzersiz.unpersist()

print("=" * 60)
print("VERI TEMIZLEME TESTI TAMAMLANDI")
print("=" * 60)

spark.stop()