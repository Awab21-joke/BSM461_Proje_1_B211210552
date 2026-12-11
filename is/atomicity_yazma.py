
# -*- coding: utf-8 -*-

import argparse
import os
import time
import signal
import threading

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

parser = argparse.ArgumentParser()

parser.add_argument(
    "--format",
    choices=["parquet", "delta"],
    required=True
)

parser.add_argument(
    "--kesinti",
    type=int,
    default=25
)

args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("Z7-Atomicity-" + args.format)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "8")

RUN_ID = "392fa7e59408"

HEDEF = (
    f"s3a://tablolar/z7/atomicity/"
    f"{RUN_ID}/{args.format}/"
)

N = 3000000


@F.udf(LongType())
def yavas_id(deger):
    if deger % 1000 == 0:
        time.sleep(0.1)

    return deger


df = (
    spark.range(0, N, numPartitions=32)
    .withColumn("id", yavas_id(F.col("id")))
    .withColumn("urun_id", (F.col("id") % 500) + 1)
    .withColumn("magaza_id", (F.col("id") % 20) + 1)
    .withColumn("adet", (F.col("id") % 10) + 1)
    .withColumn("birim_fiyat", F.lit(100.0))
    .withColumn("veri_surumu", F.lit("YENI"))
)

python_pid = os.getpid()
java_pid = os.getppid()

# Verify that the parent process is SparkSubmit.

with open(f"/proc/{java_pid}/cmdline", "rb") as f:
    cmdline = f.read()

assert b"SparkSubmit" in cmdline
assert b"atomicity_yazma.py" in cmdline


def kesinti_uygula():

    print("\n" + "=" * 60, flush=True)
    print("PLANLI KESINTI TETIKLENDI", flush=True)
    print("Format:", args.format, flush=True)
    print("Kesinti zamani:", time.time(), flush=True)
    print("Spark JVM PID:", java_pid, flush=True)
    print("Python PID:", python_pid, flush=True)
    print("SIGKILL GONDERILIYOR", flush=True)
    print("=" * 60, flush=True)

    os.kill(java_pid, signal.SIGKILL)
    os.kill(python_pid, signal.SIGKILL)


print("=" * 60, flush=True)
print("Z7 - OTOMATIK ATOMICITY DENEYI", flush=True)
print("=" * 60, flush=True)

print("Run ID:", RUN_ID, flush=True)
print("Format:", args.format, flush=True)
print("Hedef:", HEDEF, flush=True)
print("Yeni kayit sayisi:", N, flush=True)
print("Python PID:", python_pid, flush=True)
print("Spark JVM PID:", java_pid, flush=True)
print("Kesinti suresi:", args.kesinti, flush=True)

print("YAZMA BASLATILIYOR", flush=True)

baslangic = time.time()

timer = threading.Timer(
    args.kesinti,
    kesinti_uygula
)

timer.daemon = True
timer.start()

try:

    (
        df.write
        .format(args.format)
        .mode("overwrite")
        .save(HEDEF)
    )

finally:

    timer.cancel()

print("YAZMA TAMAMLANDI", flush=True)

print(
    "Yazma suresi:",
    round(time.time() - baslangic, 2),
    flush=True
)

print("KESINTI GERCEKLESMEDI", flush=True)

spark.stop()

