
# -*- coding: utf-8 -*-

import sys
import time
import math
import random
import os

from decimal import Decimal
from datetime import date, datetime

sys.path.insert(0, "/kit")

import duckdb

from pymongo import MongoClient, UpdateOne
from bson.decimal128 import Decimal128

from araclar.ortak import (
    S3_ADRES,
    S3_ANAHTAR,
    S3_GIZLI
)

print("=" * 60)
print("Z6 - MONGODB SERVING DATABASE")
print("=" * 60)


# 1. MongoDB baglantisi

client = MongoClient(
    "mongodb://mongo:27017",
    serverSelectionTimeoutMS=5000
)

print("\nMONGODB BAGLANTISI")
print(client.admin.command("ping"))

db = client["bsm461_satis"]


# 2. DuckDB ve S3 baglantisi

con = duckdb.connect()

con.execute("LOAD httpfs")

endpoint = S3_ADRES.split("://", 1)[-1]

con.execute(
    "SET s3_endpoint = ?", [endpoint]
)

con.execute(
    "SET s3_access_key_id = ?", [S3_ANAHTAR]
)

con.execute(
    "SET s3_secret_access_key = ?", [S3_GIZLI]
)

con.execute("SET s3_region = 'us-east-1'")
con.execute("SET s3_url_style = 'path'")

con.execute(
    "SET s3_use_ssl = ?",
    [S3_ADRES.startswith("https://")]
)

KAYNAK = "s3://islenmis/z5/satis/"


# 3. Tablo ve anahtar tanimlari

tablolar = {
    "genel": ("ozet_id", 1),
    "magaza": ("magaza_id", 20),
    "kategori": ("kategori", 8),
    "urun": ("urun_id", 500),
    "gunluk": ("tarih", 14)
}


# 4. BSON veri tipi donusumu

def donustur(deger):

    if isinstance(deger, Decimal):
        return Decimal128(deger)

    if isinstance(deger, datetime):
        return deger

    if isinstance(deger, date):
        return deger.isoformat()

    return deger


# 5. S3 Parquet verilerini oku

def parquet_oku(ad):

    yol = KAYNAK + ad + "/*.parquet"

    cursor = con.execute(
        "SELECT * FROM read_parquet(?)",
        [yol]
    )

    sutunlar = [
        c[0] for c in cursor.description
    ]

    satirlar = cursor.fetchall()

    belgeler = []

    for satir in satirlar:

        belge = {
            k: donustur(v)
            for k, v in zip(sutunlar, satir)
        }

        if ad == "genel":
            belge["ozet_id"] = "genel"

        belgeler.append(belge)

    return belgeler


# 6. MongoDB'ye upsert ile aktar

def veri_aktar():

    toplam = 0

    for ad, (anahtar, beklenen) in tablolar.items():

        belgeler = parquet_oku(ad)

        assert len(belgeler) == beklenen

        collection = db[ad]

        collection.create_index(
            [(anahtar, 1)],
            unique=True,
            name="benzersiz_anahtar"
        )

        islemler = [
            UpdateOne(
                {anahtar: belge[anahtar]},
                {"$set": belge},
                upsert=True
            )
            for belge in belgeler
        ]

        baslangic = time.perf_counter()

        sonuc = collection.bulk_write(
            islemler,
            ordered=False
        )

        sure = time.perf_counter() - baslangic

        sayi = collection.count_documents({})

        print(
            ad,
            "| Kaynak:", len(belgeler),
            "| MongoDB:", sayi,
            "| Yeni:", sonuc.upserted_count,
            "| Eslesen:", sonuc.matched_count,
            "| Sure (s):", round(sure, 4)
        )

        assert sayi == beklenen

        toplam += sayi

    return toplam


print("\nILK VERI AKTARIMI")

ilk_toplam = veri_aktar()

print("Toplam belge:", ilk_toplam)


# 7. Idempotency testi

print("\nIDEMPOTENCY TESTI")

ikinci_toplam = veri_aktar()

print("Ilk aktarim:", ilk_toplam)
print("Ikinci aktarim:", ikinci_toplam)

print(
    "Idempotency satir kontrolu:",
    ilk_toplam == ikinci_toplam == 543
)


# 8. Icerik kontrolu

print("\nVERI ICERIK KONTROLU")

for ad, (anahtar, beklenen) in tablolar.items():

    kaynak = parquet_oku(ad)

    hedef = list(
        db[ad].find({}, {"_id": 0})
    )

    kaynak_map = {
        b[anahtar]: b for b in kaynak
    }

    hedef_map = {
        b[anahtar]: b for b in hedef
    }

    kontrol = kaynak_map == hedef_map

    print(ad, "- Icerik kontrolu:", kontrol)

    assert kontrol


# 9. Performans olcum fonksiyonlari

def percentile(degerler, p):

    sirali = sorted(degerler)

    index = max(
        0,
        math.ceil(len(sirali) * p / 100) - 1
    )

    return sirali[index]


def performans_testi(ad, sorgu, tekrar=1000):

    # Isinma sorgulari
    for _ in range(20):
        sorgu()

    sureler = []

    for _ in range(tekrar):

        baslangic = time.perf_counter()

        sorgu()

        sure = (
            time.perf_counter() - baslangic
        ) * 1000

        sureler.append(sure)

    p50 = percentile(sureler, 50)
    p95 = percentile(sureler, 95)
    p99 = percentile(sureler, 99)

    ortalama = sum(sureler) / len(sureler)

    print("\nSORGU:", ad)
    print("Tekrar:", tekrar)
    print("Ortalama (ms):", round(ortalama, 3))
    print("p50 (ms):", round(p50, 3))
    print("p95 (ms):", round(p95, 3))
    print("p99 (ms):", round(p99, 3))
    print("Max (ms):", round(max(sureler), 3))
    print("SLA p99 <= 200 ms:", p99 <= 200)

    return p99


# 10. Index oncesi test

print("\nINDEX ONCESI TEST")

index_adlari = [
    "net_satis_idx",
    "kategori_satis_idx"
]

for ad in index_adlari:

    if ad in db.urun.index_information():
        db.urun.drop_index(ad)


def en_iyi_urunler():

    return list(
        db.urun.find(
            {},
            {"_id": 0}
        )
        .sort("net_satis", -1)
        .limit(10)
    )


def kategori_urunleri():

    return list(
        db.urun.find(
            {"kategori": "gıda"},
            {"_id": 0}
        )
        .sort("net_satis", -1)
        .limit(10)
    )


once_top10 = performans_testi(
    "Top 10 urun - Index oncesi",
    en_iyi_urunler
)

once_kategori = performans_testi(
    "Kategori - Index oncesi",
    kategori_urunleri
)

print("\nINDEX ONCESI SORGU PLANI")

plan = (
    db.urun.find({})
    .sort("net_satis", -1)
    .limit(10)
    .explain()
)

print(plan["queryPlanner"]["winningPlan"])


# 11. Index olusturma

print("\nINDEX OLUSTURMA")

db.urun.create_index(
    [("net_satis", -1)],
    name="net_satis_idx"
)

db.urun.create_index(
    [
        ("kategori", 1),
        ("net_satis", -1)
    ],
    name="kategori_satis_idx"
)

print(db.urun.index_information())


# 12. Index sonrasi test

print("\nINDEX SONRASI TEST")

sonra_top10 = performans_testi(
    "Top 10 urun - Index sonrasi",
    en_iyi_urunler
)

sonra_kategori = performans_testi(
    "Kategori - Index sonrasi",
    kategori_urunleri
)

print("\nINDEX SONRASI SORGU PLANI")

plan = (
    db.urun.find({})
    .sort("net_satis", -1)
    .limit(10)
    .explain()
)

print(plan["queryPlanner"]["winningPlan"])


# 13. Diger servis sorgulari

rng = random.Random(42)

magaza_p99 = performans_testi(
    "Magaza ID sorgusu",
    lambda: db.magaza.find_one(
        {"magaza_id": rng.randint(1, 20)}
    )
)

urun_p99 = performans_testi(
    "Urun ID sorgusu",
    lambda: db.urun.find_one(
        {"urun_id": rng.randint(1, 500)}
    )
)

genel_p99 = performans_testi(
    "Genel satis ozeti",
    lambda: db.genel.find_one(
        {"ozet_id": "genel"}
    )
)

gunluk_p99 = performans_testi(
    "Gunluk satis raporu",
    lambda: list(
        db.gunluk.find({}).sort("tarih", 1)
    )
)


# 14. Genel SLA kontrolu

print("\n" + "=" * 60)
print("Z6 - GENEL SONUCLAR")
print("=" * 60)

print("Toplam belge:", ikinci_toplam)

print(
    "Top 10 index oncesi p99:",
    round(once_top10, 3)
)

print(
    "Top 10 index sonrasi p99:",
    round(sonra_top10, 3)
)

print(
    "Kategori index oncesi p99:",
    round(once_kategori, 3)
)

print(
    "Kategori index sonrasi p99:",
    round(sonra_kategori, 3)
)

print(
    "Top 10 hizlanma:",
    round(once_top10 / sonra_top10, 2)
)

print(
    "Kategori hizlanma:",
    round(once_kategori / sonra_kategori, 2)
)

sla = all(
    p <= 200
    for p in [
        sonra_top10,
        sonra_kategori,
        magaza_p99,
        urun_p99,
        genel_p99,
        gunluk_p99
    ]
)

print("Genel SLA kontrolu:", sla)

print("=" * 60)
print("Z6 SERVING DATABASE TESTI TAMAMLANDI")
print("=" * 60)

con.close()
client.close()