from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = (
    SparkSession.builder
    .appName("Delta Lake Denetimi")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

yol = "s3a://tablolar/z7/satis/ff266140228b/"

print("\n========== DELTA LAKE DENETIMI ==========")

tablo = DeltaTable.forPath(spark, yol)

print("\nIslem gecmisi:")
tablo.history().select(
    "version", "timestamp", "operation"
).show(truncate=False)

print("\nTime Travel kontrolu:")

for surum in range(5):
    try:
        df = (
            spark.read.format("delta")
            .option("versionAsOf", surum)
            .load(yol)
        )

        print("Version", surum, "| Kayit:", df.count(), "| BASARILI")

    except Exception as e:
        print("Version", surum, "| BASARISIZ:", str(e))

print("\nGuncel tablo kayit sayisi:")
print(spark.read.format("delta").load(yol).count())

spark.stop()
