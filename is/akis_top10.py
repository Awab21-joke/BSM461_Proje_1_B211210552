

# -*- coding: utf-8 -*-

import argparse
from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

ap = argparse.ArgumentParser()

ap.add_argument(
    "--konu",
    default="satislar-top10"
)

ap.add_argument(
    "--sure",
    type=int,
    default=600
)

a = ap.parse_args()

RUN_ID = uuid4().hex[:12]

CHECKPOINT = (
    "s3a://islenmis/_checkpoint/"
    f"z8_top10/{RUN_ID}/"
)

HEDEF = (
    "s3a://islenmis/z8/"
    f"top10/{RUN_ID}/"
)

spark = (
    SparkSession.builder
    .appName("Z8-Dakikalik-Top10")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.conf.set(
    "spark.sql.shuffle.partitions", "8"
)

spark.conf.set(
    "spark.sql.session.timeZone", "UTC"
)

print("=" * 60)
print("Z8 - DAKIKALIK EN COK SATAN 10 URUN")
print("=" * 60)

print("Run ID:", RUN_ID)
print("Kafka konu:", a.konu)
print("Window: 1 dakika")
print("Watermark: 2 dakika")
print("Trigger: 10 saniye")
print("SLA: 120 saniye")
print("Checkpoint:", CHECKPOINT)
print("Cikti:", HEDEF)

SEMA = """
olay_zamani STRING,
siparis_id STRING,
magaza_id INT,
urun_id INT,
adet INT,
birim_fiyat DOUBLE,
tur STRING
"""

ham = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "kafka:29092"
    )
    .option("subscribe", a.konu)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "true")
    .load()
)

olaylar = (
    ham.select(
        F.from_json(
            F.col("value").cast("string"),
            SEMA
        ).alias("o"),

        F.col("timestamp").alias(
            "kafka_zamani"
        )
    )
    .select("o.*", "kafka_zamani")
    .withColumn(
        "olay_zamani",
        F.to_timestamp("olay_zamani")
    )
    .filter(
        F.col("olay_zamani").isNotNull()
        & F.col("siparis_id").isNotNull()
        & F.col("urun_id").between(1, 500)
        & F.col("magaza_id").between(1, 20)
        & (F.col("adet") > 0)
        & (F.col("birim_fiyat") > 0)
        & (~F.isnan("birim_fiyat"))
        & (F.col("tur") == "satis")
    )
    .withWatermark(
        "olay_zamani",
        "2 minutes"
    )
    .dropDuplicates(
        ["siparis_id", "olay_zamani"]
    )
    .withColumn(
        "satis_tutari",
        F.col("adet") * F.col("birim_fiyat")
    )
)

ozet = (
    olaylar.groupBy(
        F.window("olay_zamani", "1 minute"),
        "urun_id"
    )
    .agg(
        F.round(
            F.sum("satis_tutari"), 2
        ).alias("toplam_satis"),

        F.sum("adet").alias("toplam_adet"),

        F.count("*").alias("olay_sayisi"),

        F.max("kafka_zamani").alias(
            "son_kafka_zamani"
        ),

        F.max("olay_zamani").alias(
            "son_olay_zamani"
        )
    )
)

# Guncellenen urun-pencere ozetleri
# Her pencere icin tum urunler saklanir.

durum = {}


def batch_isle(batch_df, batch_id):

    satirlar = batch_df.collect()

    if not satirlar:
        return

    etkilenen = set()

    for r in satirlar:

        baslangic = r["window"]["start"]
        bitis = r["window"]["end"]

        pencere = (baslangic, bitis)

        anahtar = (
            baslangic,
            bitis,
            r["urun_id"]
        )

        durum[anahtar] = (
            baslangic,
            bitis,
            r["urun_id"],
            float(r["toplam_satis"]),
            int(r["toplam_adet"]),
            int(r["olay_sayisi"]),
            r["son_kafka_zamani"],
            r["son_olay_zamani"]
        )

        etkilenen.add(pencere)

    kayitlar = [
        v for v in durum.values()
        if (v[0], v[1]) in etkilenen
    ]

    sonuc = spark.createDataFrame(
        kayitlar,
        """
        pencere_baslangic TIMESTAMP,
        pencere_bitis TIMESTAMP,
        urun_id INT,
        toplam_satis DOUBLE,
        toplam_adet LONG,
        olay_sayisi LONG,
        son_kafka_zamani TIMESTAMP,
        son_olay_zamani TIMESTAMP
        """
    )

    siralama = (
        Window.partitionBy(
            "pencere_baslangic",
            "pencere_bitis"
        )
        .orderBy(
            F.desc("toplam_satis"),
            F.asc("urun_id")
        )
    )

    top10 = (
        sonuc.withColumn(
            "sira",
            F.row_number().over(siralama)
        )
        .filter(F.col("sira") <= 10)
        .withColumn(
            "batch_id",
            F.lit(batch_id)
        )
        .cache()
    )

    yol = HEDEF + f"batch_{batch_id}/"

    top10.coalesce(1).write.mode(
        "overwrite"
    ).parquet(yol)

    cevap_zamani = datetime.now(
        timezone.utc
    )

    yeni_kafka = max(
        r["son_kafka_zamani"]
        for r in satirlar
    )

    yeni_olay = max(
        r["son_olay_zamani"]
        for r in satirlar
    )

    kafka_gecikme = (
        cevap_zamani
        - yeni_kafka.replace(
            tzinfo=timezone.utc
        )
    ).total_seconds()

    olay_gecikme = (
        cevap_zamani
        - yeni_olay.replace(
            tzinfo=timezone.utc
        )
    ).total_seconds()

    print("-" * 60)
    print("Batch ID:", batch_id)
    print("Guncellenen kayit:", len(satirlar))
    print("Pencere sayisi:", len(etkilenen))

    top10.select(
        "pencere_baslangic",
        "pencere_bitis",
        "sira",
        "urun_id",
        "toplam_satis",
        "toplam_adet",
        "olay_sayisi"
    ).orderBy(
        "pencere_baslangic",
        "sira"
    ).show(50, truncate=False)

    print(
        "Kafka-cevap gecikmesi (s):",
        round(kafka_gecikme, 3)
    )

    print(
        "Olay-cevap gecikmesi (s):",
        round(olay_gecikme, 3)
    )

    print(
        "Olculen SLA:",
        "BASARILI"
        if 0 <= olay_gecikme <= 120
        else "BASARISIZ"
    )

    print("S3 cikti:", yol)

    top10.unpersist()
    
sorgu = (
    ozet.writeStream
    .outputMode("update")
    .foreachBatch(batch_isle)
    .option(
        "checkpointLocation",
        CHECKPOINT
    )
    .trigger(
        processingTime="10 seconds"
    )
    .start()
)

print("\nTOP10 STREAMING BASLATILDI")

try:
    sorgu.awaitTermination(a.sure)

finally:
    if sorgu.isActive:
        sorgu.stop()

print("=" * 60)
print("Z8 TOP10 TESTI TAMAMLANDI")
print("Run ID:", RUN_ID)
print("Checkpoint:", CHECKPOINT)
print("Cikti:", HEDEF)
print("=" * 60)

spark.stop()




