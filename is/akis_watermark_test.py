# -*- coding: utf-8 -*-

import json
import time
import argparse
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==================================================
# 1. TEST PARAMETRELERI
# ==================================================

ap = argparse.ArgumentParser()
ap.add_argument("--sure", type=int, default=300)
ap.add_argument("--konu", required=True)
ap.add_argument("--run-id", default=None)
a = ap.parse_args()

RUN_ID = a.run_id or uuid4().hex[:12]

CHECKPOINT = (
    "s3a://islenmis/_checkpoint/z8_watermark/"
    + RUN_ID + "/"
)

HEDEF = (
    "s3a://islenmis/z8/watermark/"
    + RUN_ID + "/"
)

# ==================================================
# 2. SPARK OTURUMU
# ==================================================

spark = (
    SparkSession.builder
    .appName("Z8-Akis-Performans")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.set("spark.sql.adaptive.enabled", "false")

SEMA = """
    olay_zamani STRING,
    siparis_id STRING,
    magaza_id INT,
    urun_id INT,
    adet INT,
    birim_fiyat DOUBLE,
    tur STRING
"""

print("=" * 60, flush=True)
print("Z8 - SPARK STREAMING PERFORMANS", flush=True)
print("=" * 60, flush=True)

print("Run ID:", RUN_ID, flush=True)
print("Checkpoint:", CHECKPOINT, flush=True)
print("Cikti yolu:", HEDEF, flush=True)

# ==================================================
# 3. KAFKA BAGLANTISI
# ==================================================

ham = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", a.konu)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "true")
    .load()
)

# ==================================================
# 4. JSON VERISINI AYRISTIRMA
# ==================================================

olaylar = (
    ham.select(
        F.from_json(
            F.col("value").cast("string"),
            SEMA
        ).alias("o"),

        F.col("timestamp").alias("kafka_zamani")
    )
    .select("o.*", "kafka_zamani")
    .withColumn(
        "olay_zamani",
        F.to_timestamp("olay_zamani")
    )
)

# ==================================================
# 5. VERI TEMIZLEME
# ==================================================

olaylar = olaylar.filter(
    F.col("olay_zamani").isNotNull()
    & F.col("siparis_id").isNotNull()
    & F.col("magaza_id").between(1, 20)
    & F.col("urun_id").between(1, 500)
    & (F.col("adet") > 0)
    & (F.col("birim_fiyat") > 0)
    & (~F.isnan("birim_fiyat"))
    & F.col("tur").isin(
        "satis",
        "iade",
        "stok_girisi"
    )
)

# ==================================================
# 6. WATERMARK VE DEDUPLICATION
# ==================================================

olaylar = (
    olaylar
    .withWatermark("olay_zamani", "2 minutes")
    .dropDuplicates([
        "siparis_id",
        "olay_zamani"
    ])
)

# ==================================================
# 7. SATIS VE STOK HESAPLAMALARI
# ==================================================

hesaplanan = (
    olaylar

    .withColumn(
        "satis_tutari",
        F.when(
            F.col("tur") == "satis",
            F.col("adet") * F.col("birim_fiyat")
        ).otherwise(0.0)
    )

    .withColumn(
        "iade_tutari",
        F.when(
            F.col("tur") == "iade",
            F.col("adet") * F.col("birim_fiyat")
        ).otherwise(0.0)
    )

    .withColumn(
        "stok_degisim",
        F.when(
            F.col("tur") == "satis",
            -F.col("adet")
        )
        .when(
            F.col("tur").isin(
                "iade",
                "stok_girisi"
            ),
            F.col("adet")
        )
        .otherwise(0)
    )
)

# ==================================================
# 8. PENCERELEME
# ==================================================

pencereli = (
    hesaplanan
    .groupBy(
        F.window("olay_zamani", "1 minute"),
        "urun_id"
    )
    .agg(
        F.sum(F.when(F.col("siparis_id").startswith("WM-FLUSH-"), 0).otherwise(1)).alias("olay_sayisi"),
        F.sum("satis_tutari").alias("toplam_satis"),
        F.sum("iade_tutari").alias("toplam_iade"),
        F.sum("stok_degisim").alias("stok_degisim")
    )
)

# ==================================================
# 9. STREAMING SORGUSU
# ==================================================

sorgu = (
    pencereli.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", HEDEF)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="10 seconds")
    .start()
)

print("\nSTREAMING BASLATILDI", flush=True)
print("Ilk batch bekleniyor...", flush=True)

# ==================================================
# 10. PERFORMANS DEGISKENLERI
# ==================================================

gorulen = set()

toplam_input = 0
toplam_gec = 0
toplam_tekrar = 0

dolu_batch_sayisi = 0

input_hizlari = []
isleme_hizlari = []
batch_sureleri = []

son_lag = None

# ==================================================
# 11. OFFSET FONKSIYONLARI
# ==================================================

def offset_coz(deger):

    if isinstance(deger, str):
        return json.loads(deger)

    return deger or {}


def offset_toplam(deger):

    sonuc = 0

    for konu, bolumler in deger.items():

        for bolum, offset in bolumler.items():

            sonuc += int(offset)

    return sonuc

# ==================================================
# 12. PERFORMANS METRIKLERINI OKU
# ==================================================

def metrikleri_oku():

    global toplam_input
    global toplam_gec
    global toplam_tekrar
    global dolu_batch_sayisi
    global son_lag

    for p in sorgu.recentProgress:

        batch_id = p["batchId"]

        # Ayni batch numarasina sahip farkli
        # ilerleme kayitlarini ayirt et.

        kayit_anahtari = (
            batch_id,
            p.get("timestamp"),
            p.get("numInputRows", 0)
        )

        if kayit_anahtari in gorulen:
            continue

        gorulen.add(kayit_anahtari)

        input_rows = p.get("numInputRows", 0)

        input_rate = p.get(
            "inputRowsPerSecond", 0
        )

        process_rate = p.get(
            "processedRowsPerSecond", 0
        )

        duration = p.get(
            "durationMs", {}
        ).get("triggerExecution", 0)

        watermark = p.get(
            "eventTime", {}
        ).get("watermark", "-")

        toplam_input += input_rows

        gec = 0
        tekrar = 0

        for state in p.get("stateOperators", []):

            gec += state.get(
                "numRowsDroppedByWatermark", 0
            )

            tekrar += state.get(
                "customMetrics", {}
            ).get("numDroppedDuplicateRows", 0)

        toplam_gec += gec
        toplam_tekrar += tekrar

        lag = None

        for source in p.get("sources", []):

            latest = offset_coz(
                source.get("latestOffset")
            )

            end = offset_coz(
                source.get("endOffset")
            )

            if latest and end:

                lag = max(
                    0,
                    offset_toplam(latest)
                    - offset_toplam(end)
                )

        if lag is not None:
            son_lag = lag

        # Hiz ortalamalarina sadece veri
        # iceren batch'leri dahil et.

        if input_rows > 0:

            dolu_batch_sayisi += 1

            input_hizlari.append(input_rate)
            isleme_hizlari.append(process_rate)
            batch_sureleri.append(duration)

        print("\n" + "-" * 50, flush=True)

        print("Batch ID:", batch_id, flush=True)

        print(
            "Timestamp:",
            p.get("timestamp"),
            flush=True
        )

        print("Input Rows:", input_rows, flush=True)

        print(
            "Input Rows/s:",
            round(input_rate, 2),
            flush=True
        )

        print(
            "Processed Rows/s:",
            round(process_rate, 2),
            flush=True
        )

        print(
            "Batch Duration (ms):",
            duration,
            flush=True
        )

        print("Kafka Lag:", lag, flush=True)
        print("Watermark:", watermark, flush=True)

        print(
            "Watermark Dropped:",
            gec,
            flush=True
        )

        print(
            "Duplicate Dropped:",
            tekrar,
            flush=True
        )

        print(
            "Toplam Input:",
            toplam_input,
            flush=True
        )

# ==================================================
# 13. TESTI IZLE
# ==================================================

baslangic = time.monotonic()

try:

    while time.monotonic() - baslangic < a.sure:

        if not sorgu.isActive:

            raise RuntimeError(
                str(sorgu.exception())
            )

        metrikleri_oku()

        time.sleep(2)

    metrikleri_oku()

finally:

    if sorgu.isActive:
        sorgu.stop()

    metrikleri_oku()

# ==================================================
# 14. SONUC HESAPLAMALARI
# ==================================================

def ortalama(liste):

    if not liste:
        return 0

    return sum(liste) / len(liste)


toplam_islem_suresi = sum(batch_sureleri) / 1000

agirlikli_hiz = (
    toplam_input / toplam_islem_suresi
    if toplam_islem_suresi > 0
    else 0
)

# ==================================================
# 15. TEST SONUCLARI
# ==================================================

print("\n" + "=" * 60)
print("Z8 - PERFORMANS SONUCLARI")
print("=" * 60)

print("Toplam Input:", toplam_input)

print(
    "Veri Iceren Batch Sayisi:",
    dolu_batch_sayisi
)

print(
    "Ortalama Input Rows/s:",
    round(ortalama(input_hizlari), 2)
)

print(
    "Ortalama Processed Rows/s:",
    round(ortalama(isleme_hizlari), 2)
)

print(
    "Agirlikli Processed Rows/s:",
    round(agirlikli_hiz, 2)
)

print(
    "Max Processed Rows/s:",
    round(max(isleme_hizlari, default=0), 2)
)

print(
    "Ortalama Batch Duration (ms):",
    round(ortalama(batch_sureleri), 2)
)

print(
    "Max Batch Duration (ms):",
    max(batch_sureleri, default=0)
)

print(
    "Toplam Islem Suresi (s):",
    round(toplam_islem_suresi, 2)
)

print("Son Kafka Lag:", son_lag)

print(
    "Toplam Watermark Dropped:",
    toplam_gec
)

print(
    "Toplam Duplicate Dropped:",
    toplam_tekrar
)

print("Checkpoint:", CHECKPOINT)
print("Cikti yolu:", HEDEF)

print("=" * 60)
print("Z8 PERFORMANS TESTI TAMAMLANDI")
print("=" * 60)

spark.stop()

