# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(
    "Z3-Partition-Skew"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

K = 8

# Parquet verisini oku
df = (
    spark.read.parquet(
        "s3a://islenmis/z2/satis/kodek=zstd/"
    )
    .withColumn(
        "tarih",
        F.to_date("olay_zamani")
    )
    .cache()
)

N = df.count()

print("=" * 60)
print("Z3 - PARTITIONING VE DATA SKEW")
print("=" * 60)

print("Toplam kayit:", N)
print("Partition sayisi:", K)
print("Ideal partition boyutu:", N / K)


# Partition dagilimini olc
def dagilim_olc(veri, anahtar):

    dagilim = (
        veri.withColumn(
            "partition_id",
            F.pmod(F.hash(F.col(anahtar)), F.lit(K))
        )
        .groupBy("partition_id")
        .count()
        .collect()
    )

    sayilar = {i: 0 for i in range(K)}

    for satir in dagilim:
        sayilar[satir["partition_id"]] = satir["count"]

    ortalama = N / K
    maksimum = max(sayilar.values())
    minimum = min(sayilar.values())

    skew = maksimum / ortalama

    for i in range(K):
        print(f"Partition {i}: {sayilar[i]}")

    print("En dolu partition:", maksimum)
    print("En bos partition:", minimum)
    print(f"Skew orani: {skew:.3f}")

    return skew


# Aday partition anahtarlari
anahtarlar = [
    "urun_id",
    "magaza_id",
    "tarih",
    "siparis_id"
]

sonuclar = {}

for anahtar in anahtarlar:

    print("\n" + "-" * 60)
    print("ANAHTAR:", anahtar)

    en_sicak = (
        df.groupBy(anahtar)
        .count()
        .orderBy(F.desc("count"))
        .first()
    )

    print("En sik deger:", en_sicak[anahtar])
    print("Kayit sayisi:", en_sicak["count"])

    yuzde = en_sicak["count"] / N * 100

    print(f"Toplam icindeki payi: %{yuzde:.2f}")

    sonuclar[anahtar] = dagilim_olc(
        df, anahtar
    )


# Sonuclari karsilastir
print("\n" + "=" * 60)
print("ANAHTAR KARSILASTIRMASI")

for anahtar, oran in sorted(
    sonuclar.items(),
    key=lambda x: x[1]
):
    print(f"{anahtar}: {oran:.3f}")


# En kotu anahtari bul
en_kotu = max(sonuclar, key=sonuclar.get)

print("\nEn kotu anahtar:", en_kotu)

sicak_deger = (
    df.groupBy(en_kotu)
    .count()
    .orderBy(F.desc("count"))
    .first()[en_kotu]
)

print("Sicak deger:", sicak_deger)


# Salting uygula
salted = df.withColumn(
    "salt",
    F.when(
        F.col(en_kotu).eqNullSafe(F.lit(sicak_deger)),
        F.pmod(F.hash("siparis_id"), F.lit(K))
    ).otherwise(F.lit(0))
)

salted = salted.withColumn(
    "salted_key",
    F.concat(
        F.coalesce(
            F.col(en_kotu).cast("string"),
            F.lit("__NULL__")
        ),
        F.lit("_"),
        F.col("salt").cast("string")
    )
)

print("\n" + "=" * 60)
print("SALTING SONRASI DAGILIM")

once = sonuclar[en_kotu]

sonra = dagilim_olc(
    salted,
    "salted_key"
)

iyilesme = (1 - sonra / once) * 100

print("\nSALTING SONUCLARI")
print(f"Onceki skew: {once:.3f}")
print(f"Sonraki skew: {sonra:.3f}")
print(f"Iyilesme: %{iyilesme:.2f}")

print("\nSatir kontrolu:", salted.count() == N)

df.unpersist()

print("=" * 60)
print("Z3 TESTI TAMAMLANDI")
print("=" * 60)

spark.stop()
