
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Z11-Kirilma-Kontrol") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

YOL = "s3a://islenmis/z8/watermark/37a659905983/"

df = spark.read.parquet(YOL)

print("=" * 60)
print("Z11 - KIRILMA DENEYI S3 KONTROLU")
print("=" * 60)

df.printSchema()

satir = df.count()

olay = df.agg(
    F.sum("olay_sayisi").alias("toplam")
).first()["toplam"] or 0

print("S3 Cikti Satir Sayisi:", satir)
print("S3 Toplam Olay Sayisi:", olay)
print("Spark Input:", 60000)
print("Henuz Ciktiya Yansimayan:", 60000 - olay)
print("Cikti Orani (%):", round(olay / 60000 * 100, 4))

print("=" * 60)

spark.stop()

