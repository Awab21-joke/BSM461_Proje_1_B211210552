

# -*- coding: utf-8 -*-

import argparse
from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ap = argparse.ArgumentParser()

ap.add_argument("--konu", default="satislar")
ap.add_argument("--esik", type=int, default=10)
ap.add_argument("--sure", type=int, default=300)

a = ap.parse_args()

RUN_ID = uuid4().hex[:12]

CHECKPOINT = (
    "s3a://islenmis/_checkpoint/"
    f"z8_stok_alarm/{RUN_ID}/"
)

HEDEF = (
    "s3a://islenmis/z8/"
    f"stok_alarm/{RUN_ID}/"
)

spark = (
    SparkSession.builder
    .appName("Z8-Stok-Alarm")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.conf.set(
    "spark.sql.shuffle.partitions", "8"
)

spark.conf.set(
    "spark.sql.session.timeZone", "UTC"
)


# 1. Baslangic stok verisi

stok = (
    spark.read
    .option("header", True)
    .schema(
        "urun_id INT, baslangic_stok INT"
    )
    .csv(
        "s3a://ham/satis_baslangic_stok.csv"
    )
    .cache()
)

assert stok.count() == 500

assert (
    stok.select("urun_id").distinct().count()
    == 500
)

print("=" * 60)
print("Z8 - GERCEK ZAMANLI KRITIK STOK ALARMI")
print("=" * 60)

print("Run ID:", RUN_ID)
print("Kafka konu:", a.konu)
print("Kritik stok esigi:", a.esik)
print("Alarm SLA: 120 saniye")
print("Baslangic stok kaydi:", stok.count())
print("Checkpoint:", CHECKPOINT)
print("Cikti yolu:", HEDEF)


# 2. Kafka veri kaynagi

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
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "true")
    .load()
)


# 3. Veri temizleme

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
        & F.col("tur").isin(
            "satis",
            "iade",
            "stok_girisi"
        )
    )
)


# 4. Watermark ve deduplication

olaylar = (
    olaylar
    .withWatermark(
        "olay_zamani", "2 minutes"
    )
    .dropDuplicates([
        "siparis_id",
        "olay_zamani"
    ])
)


# 5. Stok degisimi

hesaplanan = olaylar.withColumn(
    "stok_degisim",
    F.when(
        F.col("tur") == "satis",
        -F.col("adet")
    ).otherwise(
        F.col("adet")
    )
)


# 6. Urun bazinda kumulatif stok

ozet = (
    hesaplanan
    .groupBy("urun_id")
    .agg(
        F.sum("stok_degisim").alias(
            "toplam_degisim"
        ),

        F.count("*").alias(
            "olay_sayisi"
        ),

        F.max("kafka_zamani").alias(
            "son_kafka_zamani"
        ),

        F.max("olay_zamani").alias(
            "son_olay_zamani"
        )
    )
)


# 7. Alarm ve SLA olcumu

def batch_isle(batch_df, batch_id):

    sonuc = (
        batch_df
        .join(
            F.broadcast(stok),
            "urun_id",
            "inner"
        )
        .withColumn(
            "guncel_stok",
            F.col("baslangic_stok")
            + F.col("toplam_degisim")
        )
        .withColumn(
            "kritik_stok",
            F.col("guncel_stok") <= a.esik
        )
        .withColumn(
            "batch_id",
            F.lit(batch_id)
        )
        .cache()
    )

    urun_sayisi = sonuc.count()

    if urun_sayisi == 0:
        sonuc.unpersist()
        return

    # Batch bazinda idempotent cikti

    yol = HEDEF + f"batch_{batch_id}/"

    (
        sonuc.coalesce(1)
        .write
        .mode("overwrite")
        .parquet(yol)
    )

    # S3 yazma tamamlandiktan sonra olcum

    alarm_zamani = datetime.now(
        timezone.utc
    )

    alarmlar = (
        sonuc
        .filter(F.col("kritik_stok"))
        .withColumn(
            "alarm_zamani",
            F.lit(alarm_zamani)
        )
        .withColumn(
            "alarm_gecikme_s",
            F.round(
                F.col("alarm_zamani").cast("double")
                - F.col("son_kafka_zamani").cast("double"),
                3
            )
        )
        .withColumn(
            "olay_gecikme_s",
            F.round(
                F.col("alarm_zamani").cast("double")
                - F.col("son_olay_zamani").cast("double"),
                3
            )
        )
        .cache()
    )

    alarm_sayisi = alarmlar.count()

    print("\n" + "-" * 60)
    print("Batch ID:", batch_id)
    print("Guncellenen urun:", urun_sayisi)
    print("Kritik stok alarmi:", alarm_sayisi)

    if alarm_sayisi > 0:

        alarmlar.select(
            "urun_id",
            "baslangic_stok",
            "toplam_degisim",
            "guncel_stok",
            "alarm_gecikme_s",
            "olay_gecikme_s"
        ).show(20, truncate=False)

        metrik = alarmlar.agg(

            F.avg(
                "alarm_gecikme_s"
            ).alias("ortalama"),

            F.max(
                "alarm_gecikme_s"
            ).alias("maksimum"),

            F.sum(
                F.when(
                    F.col("alarm_gecikme_s") > 120,
                    1
                ).otherwise(0)
            ).alias("sla_asimi")

        ).collect()[0]

        print(
            "Ortalama Kafka-alarm gecikmesi (s):",
            round(metrik["ortalama"], 3)
        )

        print(
            "Maksimum Kafka-alarm gecikmesi (s):",
            metrik["maksimum"]
        )

        print(
            "120 saniye SLA asimi:",
            metrik["sla_asimi"]
        )

        (
            alarmlar.coalesce(1)
            .write
            .mode("overwrite")
            .parquet(
                HEDEF + f"alarm_{batch_id}/"
            )
        )

    alarmlar.unpersist()
    sonuc.unpersist()


# 8. Streaming baslat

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

print("\nSTOK ALARM STREAMING BASLATILDI")

try:

    sorgu.awaitTermination(a.sure)

finally:

    if sorgu.isActive:
        sorgu.stop()

print("\n" + "=" * 60)
print("Z8 STOK ALARM TESTI TAMAMLANDI")
print("Run ID:", RUN_ID)
print("Checkpoint:", CHECKPOINT)
print("Cikti yolu:", HEDEF)
print("=" * 60)

spark.stop()

