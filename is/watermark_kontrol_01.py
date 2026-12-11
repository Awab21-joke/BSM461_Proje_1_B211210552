from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z8-Watermark-Kontrol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(
    "s3a://islenmis/z8/watermark/892326fcc268/"
)

print("Z8 - WATERMARK CIKTI KONTROLU")

df.agg(
    F.count("*").alias("toplam_satir"),
    F.sum("olay_sayisi").alias("toplam_olay")
).show(truncate=False)

df.agg(
    F.min("window.start").alias("ilk_pencere"),
    F.max("window.end").alias("son_pencere")
).show(truncate=False)

spark.stop()

