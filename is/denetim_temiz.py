from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Temiz Veri Denetimi")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("s3a://islenmis/temiz/satis/")

toplam = df.count()
benzersiz = df.select("siparis_id").distinct().count()
tekrar = toplam - benzersiz

print("\n========== TEMIZ VERI DENETIMI ==========")
print("Toplam kayit:", toplam)
print("Benzersiz siparis:", benzersiz)
print("Tekrar eden kayit:", tekrar)
print("Beklenen kayit:", 99604)
print("Kayit kontrolu:", toplam == 99604)
print("Tekrar kontrolu:", tekrar == 0)

print("\nOlay turleri:")
df.groupBy("tur").count().show()

print("\nVeri semasi:")
df.printSchema()

spark.stop()
