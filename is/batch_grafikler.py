



# -*- coding: utf-8 -*-

from pathlib import Path
from pymongo import MongoClient
from bson.decimal128 import Decimal128

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

# 1. Kanit klasoru

ROOT = Path(__file__).resolve().parents[1]
KANIT = ROOT / "kanit"
KANIT.mkdir(exist_ok=True)

# 2. MongoDB baglantisi

client = MongoClient(
    "mongodb://localhost:27017",
    serverSelectionTimeoutMS=5000
)

client.admin.command("ping")
db = client["bsm461_satis"]

print("=" * 60)
print("Z10 - TOPLU ANALIZ GRAFIKLERI")
print("=" * 60)

# 3. Veri okuma

magaza = pd.DataFrame(
    list(db.magaza.find({}, {"_id": 0}))
)

kategori = pd.DataFrame(
    list(db.kategori.find({}, {"_id": 0}))
)

if magaza.empty or kategori.empty:
    raise RuntimeError("MongoDB verileri bulunamadi.")

# 4. Decimal128 donusumu

def sayiya_cevir(deger):
    if isinstance(deger, Decimal128):
        return float(deger.to_decimal())
    return float(deger)


magaza["net_satis"] = magaza[
    "net_satis"
].map(sayiya_cevir)

kategori["brut_kar"] = kategori[
    "brut_kar"
].map(sayiya_cevir)

kategori["kar_marji"] = kategori[
    "kar_marji"
].map(sayiya_cevir)

print("Magaza sayisi:", len(magaza))
print("Kategori sayisi:", len(kategori))

# 5. Grafik ayarlari

plt.rcParams["font.family"] = "DejaVu Sans"
plt.rcParams["font.size"] = 11

def milyon(x, pos):
    return f"{x / 1000000:.1f}"

# 6. Grafik 1 - Magaza performansi

magaza = magaza.sort_values(
    "net_satis",
    ascending=False
)

en_iyi_magaza = magaza.iloc[0]

magaza_grafik = magaza.sort_values(
    "net_satis",
    ascending=True
)

fig, ax = plt.subplots(figsize=(12, 9))

ax.barh(
    magaza_grafik["magaza_id"].map(
        lambda x: f"Mağaza {x}"
    ),
    magaza_grafik["net_satis"],
    color="#2563eb"
)

ax.set_title(
    "Mağazalara Göre Net Satış Performansı",
    fontsize=17,
    fontweight="bold"
)

ax.set_xlabel("Net Satış (Milyon TL)")
ax.set_ylabel("Mağaza")

ax.xaxis.set_major_formatter(
    FuncFormatter(milyon)
)

ax.grid(axis="x", alpha=0.25)
ax.set_axisbelow(True)

fig.tight_layout()

grafik1 = KANIT / "Z10_magaza_performansi.png"

fig.savefig(
    grafik1,
    dpi=200,
    bbox_inches="tight"
)

plt.close(fig)

# 7. Grafik 2 - Kategori karliligi

kategori = kategori.sort_values(
    "brut_kar",
    ascending=False
)

en_iyi_kategori = kategori.iloc[0]

kategori_grafik = kategori.sort_values(
    "brut_kar",
    ascending=True
)

fig, ax = plt.subplots(figsize=(11, 6))

ax.barh(
    kategori_grafik["kategori"],
    kategori_grafik["brut_kar"],
    color="#16a34a"
)

ax.set_title(
    "Kategorilere Göre Brüt Kâr",
    fontsize=17,
    fontweight="bold"
)

ax.set_xlabel("Brüt Kâr (Milyon TL)")
ax.set_ylabel("Ürün Kategorisi")

ax.xaxis.set_major_formatter(
    FuncFormatter(milyon)
)

ax.grid(axis="x", alpha=0.25)
ax.set_axisbelow(True)

fig.tight_layout()

grafik2 = KANIT / "Z10_kategori_karliligi.png"

fig.savefig(
    grafik2,
    dpi=200,
    bbox_inches="tight"
)

plt.close(fig)

# 8. Bulgular

toplam_net_satis = magaza["net_satis"].sum()
toplam_brut_kar = kategori["brut_kar"].sum()

magaza_pay = (
    en_iyi_magaza["net_satis"]
    / toplam_net_satis * 100
)

kategori_pay = (
    en_iyi_kategori["brut_kar"]
    / toplam_brut_kar * 100
)

bulgu1 = (
    f"Mağaza {int(en_iyi_magaza['magaza_id'])}, "
    f"{en_iyi_magaza['net_satis']:,.2f} TL "
    f"net satış ile ilk sıradadır ve toplam "
    f"net satışın %{magaza_pay:.2f}'sini "
    f"oluşturmaktadır."
)

bulgu2 = (
    f"{en_iyi_kategori['kategori']} kategorisi, "
    f"{en_iyi_kategori['brut_kar']:,.2f} TL "
    f"brüt kâr ile ilk sıradadır ve toplam "
    f"brüt kârın %{kategori_pay:.2f}'sini "
    f"oluşturmaktadır."
)

print("\nSORU 1 - MAGAZA PERFORMANSI")

print(
    magaza[
        ["magaza_id", "net_satis"]
    ].to_string(index=False)
)

print("\nBULGU 1:")
print(bulgu1)

print("\nSORU 2 - KATEGORI KARLILIGI")

print(
    kategori[
        ["kategori", "brut_kar", "kar_marji"]
    ].to_string(index=False)
)

print("\nBULGU 2:")
print(bulgu2)

# 9. Bulgulari dosyaya kaydet

bulgu_dosyasi = KANIT / "Z10_grafik_bulgulari.txt"

with open(
    bulgu_dosyasi,
    "w",
    encoding="utf-8"
) as f:

    f.write("Z10 - TOPLU ANALİZ BULGULARI\n")
    f.write("Grup: B211210552\n")
    f.write("Senaryo: Satış\n\n")

    f.write("Veri kaynağı: MongoDB bsm461_satis\n\n")

    f.write("GRAFİK 1 - MAĞAZA PERFORMANSI\n")
    f.write(bulgu1 + "\n\n")

    f.write("GRAFİK 2 - KATEGORİ KÂRLILIĞI\n")
    f.write(bulgu2 + "\n\n")

    f.write(
        "Not: Grafikler mevcut toplu analiz "
        "sonuçlarına dayanmaktadır.\n"
    )

    f.write(
        "Kategori sıralaması kâr marjına değil, "
        "toplam brüt kâra göre yapılmıştır.\n"
    )

    f.write(
        "Finansal değerler grafik üretimi için "
        "Decimal128 biçiminden float biçimine "
        "dönüştürülmüştür.\n"
    )

print("\nKAYDEDILEN DOSYALAR")

print(grafik1)
print(grafik2)
print(bulgu_dosyasi)

client.close()

print("=" * 60)
print("Z10 GRAFIKLERI BASARIYLA OLUSTURULDU")
print("=" * 60)
