# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("akis-kontrol").getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("s3a://islenmis/akis/satis/")

print("Toplam satir sayisi:", df.count())

df.show(20, truncate=False)

df.agg(
    F.sum("olay_sayisi").alias("toplam_olay"),
    F.round(F.sum("toplam_satis"), 2).alias("toplam_satis"),
    F.round(F.sum("toplam_iade"), 2).alias("toplam_iade"),
    F.sum("stok_degisim").alias("toplam_stok_degisim")
).show(truncate=False)

spark.stop()