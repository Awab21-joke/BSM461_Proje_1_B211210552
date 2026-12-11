
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from uuid import uuid4

spark = (
    SparkSession.builder
    .appName("Z7-Delta-Yonetimi")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.conf.set("spark.sql.shuffle.partitions", "8")

KAYNAK = "s3a://islenmis/temiz/satis/"

RUN_ID = uuid4().hex[:12]

HEDEF = (
    "s3a://tablolar/z7/satis/"
    + RUN_ID + "/"
)

TEST_ID_1 = "Z7_TEST_001"
TEST_ID_2 = "Z7_TEST_002"

print("=" * 60)
print("Z7 - DELTA LAKE VE TIME TRAVEL")
print("=" * 60)

print("Delta tablo yolu:", HEDEF)


# 1. Temiz veriyi oku

df = spark.read.parquet(KAYNAK).cache()

N = df.count()

print("\nKAYNAK VERI")
print("Toplam kayit:", N)

df.printSchema()

assert N > 0

assert df.filter(
    F.col("siparis_id").isin(
        TEST_ID_1, TEST_ID_2
    )
).count() == 0


# 2. Version 0 - Delta tablo olusturma

print("\nVERSION 0 - CREATE")

(
    df.write
    .format("delta")
    .mode("errorifexists")
    .save(HEDEF)
)

delta = DeltaTable.forPath(spark, HEDEF)


def surum():

    return delta.history(1).select(
        "version"
    ).first()["version"]


def delta_oku():

    return spark.read.format("delta").load(HEDEF)


def durum(baslik):

    print("\n", baslik)
    print("Version:", surum())
    print("Toplam kayit:", delta_oku().count())

    delta_oku().filter(
        F.col("siparis_id").isin(
            TEST_ID_1, TEST_ID_2
        )
    ).show(truncate=False)


durum("CREATE SONUCU")

assert surum() == 0
assert delta_oku().count() == N


# 3. Test kaydi olusturma

ornek = df.limit(1)


def test_kaydi(siparis_id, adet):

    kayit = (
        ornek
        .withColumn(
            "siparis_id",
            F.lit(siparis_id)
        )
        .withColumn(
            "magaza_id",
            F.lit(1)
        )
        .withColumn(
            "urun_id",
            F.lit(1)
        )
        .withColumn(
            "adet",
            F.lit(adet)
        )
        .withColumn(
            "birim_fiyat",
            F.lit(100.0)
        )
        .withColumn(
            "tur",
            F.lit("satis")
        )
    )

    return kayit.select(*[
        F.col(alan.name)
        .cast(alan.dataType)
        .alias(alan.name)
        for alan in df.schema.fields
    ])


# 4. Version 1 - INSERT

print("\nVERSION 1 - INSERT")

yeni = test_kaydi(TEST_ID_1, 2)

(
    yeni.write
    .format("delta")
    .mode("append")
    .save(HEDEF)
)

durum("INSERT SONUCU")

assert surum() == 1
assert delta_oku().count() == N + 1


# 5. Version 2 - UPDATE

print("\nVERSION 2 - UPDATE")

delta.update(
    condition=F.col("siparis_id") == TEST_ID_1,
    set={
        "adet": F.lit(5)
    }
)

durum("UPDATE SONUCU")

assert surum() == 2
assert delta_oku().count() == N + 1

assert delta_oku().filter(
    F.col("siparis_id") == TEST_ID_1
).first()["adet"] == 5


# 6. Version 3 - MERGE

print("\nVERSION 3 - MERGE")

merge_verisi = (
    test_kaydi(TEST_ID_1, 8)
    .unionByName(
        test_kaydi(TEST_ID_2, 3)
    )
)

(
    delta.alias("hedef")
    .merge(
        merge_verisi.alias("kaynak"),
        "hedef.siparis_id = kaynak.siparis_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

durum("MERGE SONUCU")

assert surum() == 3
assert delta_oku().count() == N + 2

assert delta_oku().filter(
    F.col("siparis_id") == TEST_ID_1
).first()["adet"] == 8

assert delta_oku().filter(
    F.col("siparis_id") == TEST_ID_2
).first()["adet"] == 3


# 7. Version 4 - DELETE

print("\nVERSION 4 - DELETE")

delta.delete(
    F.col("siparis_id").isin(
        TEST_ID_1, TEST_ID_2
    )
)

durum("DELETE SONUCU")

assert surum() == 4
assert delta_oku().count() == N


# 8. Delta History

print("\nDELTA HISTORY")

delta.history().select(
    "version",
    "timestamp",
    "operation",
    "operationMetrics"
).show(20, truncate=False)


# 9. Time Travel

print("\nTIME TRAVEL TESTI")


def eski_surum(version):

    return (
        spark.read
        .format("delta")
        .option("versionAsOf", version)
        .load(HEDEF)
    )


beklenen = {
    0: (N, {}),
    1: (N + 1, {TEST_ID_1: 2}),
    2: (N + 1, {TEST_ID_1: 5}),
    3: (N + 2, {
        TEST_ID_1: 8,
        TEST_ID_2: 3
    }),
    4: (N, {})
}

for v, (beklenen_sayi, beklenen_test) in beklenen.items():

    gecmis = eski_surum(v)

    sayi = gecmis.count()

    test_satirlari = gecmis.filter(
        F.col("siparis_id").isin(
            TEST_ID_1, TEST_ID_2
        )
    ).select(
        "siparis_id", "adet"
    ).collect()

    test_sonucu = {
        r["siparis_id"]: r["adet"]
        for r in test_satirlari
    }

    kontrol = (
        sayi == beklenen_sayi
        and test_sonucu == beklenen_test
        and len(test_satirlari) == len(beklenen_test)
    )

    print(
        "Version:", v,
        "| Kayit:", sayi,
        "| Test verisi:", test_sonucu,
        "| Kontrol:", kontrol
    )

    assert kontrol


# 10. Ilk ve son surum icerik kontrolu

print("\nVERI BUTUNLUGU KONTROLU")

v0 = eski_surum(0).select(*df.columns)

v4 = eski_surum(4).select(*df.columns)

kaynak_kontrol = (
    df.exceptAll(v0).count() == 0
    and v0.exceptAll(df).count() == 0
)

surum_kontrol = (
    v0.exceptAll(v4).count() == 0
    and v4.exceptAll(v0).count() == 0
)

print(
    "Kaynak ve Version 0 ayni:",
    kaynak_kontrol
)

print(
    "Version 0 ve Version 4 ayni:",
    surum_kontrol
)

assert kaynak_kontrol
assert surum_kontrol


# 11. Sonuclar

print("\n" + "=" * 60)
print("Z7 - GENEL SONUCLAR")
print("=" * 60)

print("Delta tablo yolu:", HEDEF)
print("Baslangic kayit:", N)
print("Son kayit:", delta_oku().count())
print("Son version:", surum())
print("Toplam version:", surum() + 1)

print("INSERT: True")
print("UPDATE: True")
print("MERGE: True")
print("DELETE: True")
print("Time Travel: True")
print("Veri butunlugu:", surum_kontrol)

print("=" * 60)
print("Z7 DELTA LAKE TESTI TAMAMLANDI")
print("=" * 60)

df.unpersist()

spark.stop()