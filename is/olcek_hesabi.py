# -*- coding: utf-8 -*-

import sys

sys.path.insert(0, "/kit")

from araclar.ortak import s3

# Senaryo parametreleri
ORTALAMA_HIZ = 200
TEPE_HIZ = 800
SAKLAMA_GUN = 30
ORNEK_SATIR = 100000

# S3 ham veri boyutunu ölç
client = s3()

dosyalar = []

for sayfa in client.get_paginator("list_objects_v2").paginate(
    Bucket="ham",
    Prefix="satis/"
):
    dosyalar.extend(
        o for o in sayfa.get("Contents", [])
        if o["Key"].endswith(".jsonl")
    )

toplam_boyut = sum(o["Size"] for o in dosyalar)

ortalama_boyut = toplam_boyut / ORNEK_SATIR

# Ölçek hesaplamaları
gunluk_olay = ORTALAMA_HIZ * 86400
aylik_olay = gunluk_olay * SAKLAMA_GUN

gunluk_boyut = gunluk_olay * ortalama_boyut
aylik_boyut = aylik_olay * ortalama_boyut

ortalama_bant = ORTALAMA_HIZ * ortalama_boyut
tepe_bant = TEPE_HIZ * ortalama_boyut

# Sonuçlar
print("=" * 50)
print("Z1 - OLCEK HESABI")
print("=" * 50)

print("\n1. OLCULEN VERILER")
print("Dosya sayisi:", len(dosyalar))
print("Ornek satir sayisi:", ORNEK_SATIR)
print("Toplam boyut (byte):", toplam_boyut)
print(f"Ortalama olay boyutu: {ortalama_boyut:.2f} byte")

print("\n2. SENARYO PARAMETRELERI")
print("Ortalama hiz:", ORTALAMA_HIZ, "olay/s")
print("Tepe hiz:", TEPE_HIZ, "olay/s")
print("Saklama suresi:", SAKLAMA_GUN, "gun")

print("\n3. KAPASITE HESAPLARI")
print("Gunluk olay:", gunluk_olay)
print("30 gunluk olay:", aylik_olay)
print(f"Gunluk depolama: {gunluk_boyut / 1e9:.2f} GB")
print(f"30 gunluk depolama: {aylik_boyut / 1e9:.2f} GB")

print("\n4. AG BANT GENISLIGI")
print(f"Ortalama trafik: {ortalama_bant / 1000:.2f} KB/s")
print(f"Tepe trafik: {tepe_bant / 1000:.2f} KB/s")
print(f"Ortalama trafik: {ortalama_bant * 8 / 1e6:.3f} Mbps")
print(f"Tepe trafik: {tepe_bant * 8 / 1e6:.3f} Mbps")

print("=" * 50)