
# -*- coding: utf-8 -*-

import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Z5-Batch-Analiz"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

SATIS = "s3a://islenmis/z4/compaction/sonra/"

URUN = "s3a://ham/boyut/satis/urunler.csv"

MAGAZA = "s3a://ham/boyut/satis/magazalar.csv"

HEDEF = "s3a://islenmis/z5/satis/"

print("=" * 60)
print("Z5 - SPARK BATCH ANALIZ VE JOIN")
print("=" * 60)


# 1. Veri kaynaklarini oku

satis = spark.read.parquet(SATIS).cache()

urun = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(URUN)
    .withColumn(
        "urun_id",
        F.col("urun_id").cast("long")
    )
    .cache()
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
    .cache()
)

N = satis.count()

print("\nVERI KAYNAKLARI")

print("Satis kayitlari:", N)
print("Urun sayisi:", urun.count())
print("Magaza sayisi:", magaza.count())

print("\nURUN SEMASI")
urun.printSchema()

print("\nMAGAZA SEMASI")
magaza.printSchema()


# 2. Boyut tablolari kontrolu

assert urun.count() == 500
assert magaza.count() == 20

assert (
    urun.select("urun_id").distinct().count()
    == urun.count()
)

assert (
    magaza.select("magaza_id").distinct().count()
    == magaza.count()
)

eksik_urun = satis.join(
    urun,
    "urun_id",
    "left_anti"
).count()

eksik_magaza = satis.join(
    magaza,
    "magaza_id",
    "left_anti"
).count()

print("\nJOIN ANAHTAR KONTROLU")

print("Eslesmeyen urun:", eksik_urun)
print("Eslesmeyen magaza:", eksik_magaza)

assert eksik_urun == 0
assert eksik_magaza == 0


# 3. Join performans testi

spark.conf.set(
    "spark.sql.autoBroadcastJoinThreshold",
    "-1"
)

spark.conf.set(
    "spark.sql.adaptive.enabled",
    "false"
)

spark.conf.set(
    "spark.sql.shuffle.partitions",
    "8"
)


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
        satis
        .join(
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


def join_testi(fonksiyon):

    sureler = []
    sonuc = None

    for i in range(3):

        baslangic = time.perf_counter()

        veri = fonksiyon()

        sonuc = (
            veri.agg(
                F.count("*").alias("kayit"),
                F.count("kategori").alias("kategori"),
                F.sum("birim_maliyet").alias("maliyet"),
                F.sum("magaza_id").alias("magaza")
            )
            .collect()[0]
        )

        sureler.append(
            time.perf_counter() - baslangic
        )

    return sum(sureler) / len(sureler), sonuc


print("\nSORT MERGE JOIN TESTI")

merge_sure, merge_sonuc = join_testi(
    sort_merge_join
)

print(
    "Ortalama sure (s):",
    round(merge_sure, 3)
)

print("Sonuc:", merge_sonuc)

sort_merge_join().explain()


print("\nBROADCAST JOIN TESTI")

broadcast_sure, broadcast_sonuc = join_testi(
    broadcast_join
)

print(
    "Ortalama sure (s):",
    round(broadcast_sure, 3)
)

print("Sonuc:", broadcast_sonuc)

broadcast_join().explain()

print(
    "Join satir kontrolu:",
    merge_sonuc["kayit"]
    == broadcast_sonuc["kayit"]
    == N
)

print(
    "Join sonuc kontrolu:",
    merge_sonuc["kayit"] == broadcast_sonuc["kayit"]
    and merge_sonuc["kategori"] == broadcast_sonuc["kategori"]
    and merge_sonuc["magaza"] == broadcast_sonuc["magaza"]
    and abs(
        merge_sonuc["maliyet"]
        - broadcast_sonuc["maliyet"]
    ) < 0.01
)

print(
    "Performans katsayisi:",
    round(merge_sure / broadcast_sure, 2)
)


# 4. Zenginlestirilmis satis tablosu

df = broadcast_join().cache()

print("\nJOIN SONRASI KAYIT:", df.count())

df.show(5, truncate=False)


# 5. Finansal hesaplamalar

fiyat = F.col("birim_fiyat").cast(
    "decimal(18,2)"
)

maliyet = F.col("birim_maliyet").cast(
    "decimal(18,2)"
)

satis_mi = F.col("tur") == "satis"
iade_mi = F.col("tur") == "iade"

df = (
    df.withColumn(
        "satis_tutari",
        F.when(
            satis_mi,
            F.col("adet") * fiyat
        ).otherwise(0)
    )
    .withColumn(
        "iade_tutari",
        F.when(
            iade_mi,
            F.col("adet") * fiyat
        ).otherwise(0)
    )
    .withColumn(
        "net_satis",
        F.col("satis_tutari")
        - F.col("iade_tutari")
    )
    .withColumn(
        "brut_kar",
        F.when(
            satis_mi,
            F.col("adet") * (fiyat - maliyet)
        ).when(
            iade_mi,
            -F.col("adet") * (fiyat - maliyet)
        ).otherwise(0)
    )
    .withColumn(
        "stok_degisim",
        F.when(
            satis_mi,
            -F.col("adet")
        ).when(
            iade_mi,
            F.col("adet")
        ).when(
            F.col("tur") == "stok_girisi",
            F.col("adet")
        ).otherwise(0)
    )
    .cache()
)


# 6. Genel satis ozeti

print("\nGENEL SATIS OZETI")

genel = df.agg(

    F.count("*").alias("toplam_olay"),

    F.sum(
        F.when(satis_mi, 1).otherwise(0)
    ).alias("satis_olayi"),

    F.sum(
        F.when(iade_mi, 1).otherwise(0)
    ).alias("iade_olayi"),

    F.sum(
        F.when(
            F.col("tur") == "stok_girisi", 1
        ).otherwise(0)
    ).alias("stok_giris_olayi"),

    F.sum("satis_tutari").alias("toplam_satis"),

    F.sum("iade_tutari").alias("toplam_iade"),

    F.sum("net_satis").alias("net_satis"),

    F.sum("brut_kar").alias("brut_kar")

)

genel.show(truncate=False)


# 7. Batch Soru 1: Magaza performansi

print("\nBATCH SORU 1 - MAGAZA PERFORMANSI")

magaza_analiz = (
    df.groupBy("magaza_id")
    .agg(
        F.sum("satis_tutari").alias("toplam_satis"),

        F.sum("iade_tutari").alias("toplam_iade"),

        F.sum("net_satis").alias("net_satis"),

        F.sum("brut_kar").alias("brut_kar"),

        F.sum(
            F.when(satis_mi, 1).otherwise(0)
        ).alias("satis_sayisi"),

        F.sum(
            F.when(iade_mi, 1).otherwise(0)
        ).alias("iade_sayisi")
    )
    .withColumn(
        "iade_orani",
        F.when(
            F.col("satis_sayisi") > 0,
            F.round(
                F.col("iade_sayisi")
                / F.col("satis_sayisi") * 100,
                2
            )
        )
    )
    .orderBy(F.desc("net_satis"))
)

magaza_analiz.show(20, truncate=False)


# 8. Batch Soru 2: Kategori karliligi

print("\nBATCH SORU 2 - KATEGORI KARLILIGI")

kategori_analiz = (
    df.groupBy("kategori")
    .agg(
        F.sum("satis_tutari").alias("toplam_satis"),

        F.sum("iade_tutari").alias("toplam_iade"),

        F.sum("net_satis").alias("net_satis"),

        F.sum("brut_kar").alias("brut_kar")
    )
    .withColumn(
        "kar_marji",
        F.when(
            F.col("net_satis") > 0,
            F.round(
                F.col("brut_kar")
                / F.col("net_satis") * 100,
                2
            )
        )
    )
    .orderBy(F.desc("brut_kar"))
)

kategori_analiz.show(20, truncate=False)


# 9. Urun performansi

print("\nEN COK NET SATIS YAPAN 10 URUN")

urun_analiz = (
    df.groupBy(
        "urun_id",
        "kategori",
        "marka"
    )
    .agg(
        F.sum("net_satis").alias("net_satis"),
        F.sum("brut_kar").alias("brut_kar"),
        F.sum("stok_degisim").alias("stok_degisim")
    )
    .orderBy(F.desc("net_satis"))
)

urun_analiz.show(10, truncate=False)


# 10. Gunluk satis analizi

print("\nGUNLUK SATIS ANALIZI")

gunluk = (
    df.groupBy("tarih")
    .agg(
        F.sum("satis_tutari").alias("toplam_satis"),
        F.sum("iade_tutari").alias("toplam_iade"),
        F.sum("net_satis").alias("net_satis"),
        F.sum("brut_kar").alias("brut_kar")
    )
    .orderBy("tarih")
)

gunluk.show(30, truncate=False)


# 11. Analiz sonuclarini S3'e kaydet

print("\nS3 KAYIT ISLEMI")

tablolar = {
    "genel": genel,
    "magaza": magaza_analiz,
    "kategori": kategori_analiz,
    "urun": urun_analiz,
    "gunluk": gunluk
}

for ad, tablo in tablolar.items():

    yol = HEDEF + ad + "/"

    (
        tablo.coalesce(1)
        .write
        .mode("overwrite")
        .option("compression", "zstd")
        .parquet(yol)
    )

    kayit = spark.read.parquet(yol).count()

    print(ad, "- Kaydedilen satir:", kayit)


print("\n" + "=" * 60)
print("Z5 BATCH ANALIZ TESTI TAMAMLANDI")
print("=" * 60)

spark.catalog.clearCache()

spark.stop()