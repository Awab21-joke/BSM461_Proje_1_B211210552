
# -*- coding: utf-8 -*-

import os
import sys
import io

from pathlib import Path
from datetime import datetime

import pandas as pd
import streamlit as st
import plotly.express as px

from pymongo import MongoClient
from bson.decimal128 import Decimal128


# ==========================================================
# 1. PROJE VE BAGLANTI AYARLARI
# ==========================================================

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

os.environ["S3_ADRES"] = "http://localhost:8333"

from araclar.ortak import s3


st.set_page_config(
    page_title="BSM461 Satış Paneli",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)


@st.cache_resource
def baglantilar():

    mongo = MongoClient(
        "mongodb://localhost:27017",
        serverSelectionTimeoutMS=5000
    )

    return mongo["bsm461_satis"], s3()


db, s3_client = baglantilar()


# ==========================================================
# 2. MONGODB VERI OKUMA
# ==========================================================

def mongo_oku(koleksiyon):

    belgeler = list(
        db[koleksiyon].find({}, {"_id": 0})
    )

    for belge in belgeler:

        for k, v in belge.items():

            if isinstance(v, Decimal128):
                belge[k] = float(v.to_decimal())

    return pd.DataFrame(belgeler)


# ==========================================================
# 3. S3 PARQUET VERI OKUMA
# ==========================================================

def s3_parquet_oku(prefix):

    tablolar = []

    paginator = s3_client.get_paginator(
        "list_objects_v2"
    )

    for sayfa in paginator.paginate(
        Bucket="islenmis",
        Prefix=prefix
    ):

        for nesne in sayfa.get("Contents", []):

            key = nesne["Key"]

            if not key.endswith(".parquet"):
                continue

            response = s3_client.get_object(
                Bucket="islenmis",
                Key=key
            )

            body = response["Body"]

            try:
                veri = body.read()
            finally:
                body.close()

            tablolar.append(
                pd.read_parquet(io.BytesIO(veri))
            )

    if not tablolar:
        return pd.DataFrame()

    return pd.concat(
        tablolar,
        ignore_index=True
    )


# ==========================================================
# 4. SON TAMAMLANAN BATCH
# ==========================================================

def son_batch_oku(prefix):

    batchler = set()

    paginator = s3_client.get_paginator(
        "list_objects_v2"
    )

    for sayfa in paginator.paginate(
        Bucket="islenmis",
        Prefix=prefix
    ):

        for nesne in sayfa.get("Contents", []):

            key = nesne["Key"]

            kalan = key[len(prefix):]

            klasor = kalan.split("/")[0]

            if (
                klasor.startswith("batch_")
                and key.endswith("/_SUCCESS")
            ):

                numara = klasor.split("_")[-1]

                if numara.isdigit():
                    batchler.add(int(numara))

    if not batchler:
        return pd.DataFrame(), None

    son_batch = max(batchler)

    df = s3_parquet_oku(
        f"{prefix}batch_{son_batch}/"
    )

    return df, son_batch


# ==========================================================
# 5. YARDIMCI FONKSIYONLAR
# ==========================================================

def para(deger):

    if pd.isna(deger):
        return "—"

    return f"{float(deger):,.2f} TL"


def sutun_bul(df, adaylar):

    for ad in adaylar:

        if ad in df.columns:
            return ad

    return None


# ==========================================================
# 6. DASHBOARD BASLIK VE SIDEBAR
# ==========================================================

st.title("📊 Satış ve Stok Analiz Paneli")

st.caption(
    "BSM461 Büyük Veri Projesi | "
    "Grup: B211210552 | Senaryo: Satış"
)

st.sidebar.header("Panel Ayarları")

otomatik = st.sidebar.checkbox(
    "Otomatik yenileme",
    value=True
)

top10_run_id = st.sidebar.text_input(
    "Top10 Run ID",
    value="e9f08845b448"
).strip()

st.sidebar.info(
    "Veri kaynakları: MongoDB ve S3\n\n"
    "Yenileme aralığı: 10 saniye\n\n"
    "Batch verileri: Z5 / Z6\n\n"
    "Akış sonuçları: Z8 / Z9"
)

st.sidebar.caption(
    "Kafka → Spark → S3 → Streamlit"
)

if st.sidebar.button("Şimdi yenile"):
    st.rerun()


# ==========================================================
# 7. OTOMATIK YENILENEN DASHBOARD
# ==========================================================

@st.fragment(
    run_every="10s" if otomatik else None
)
def panel():

    st.caption(
        "Son okuma zamanı: "
        + datetime.now().strftime(
            "%d.%m.%Y %H:%M:%S"
        )
    )

    # ------------------------------------------------------
    # 7.1 MongoDB verileri
    # ------------------------------------------------------

    try:

        genel = mongo_oku("genel")
        gunluk = mongo_oku("gunluk")
        kategori = mongo_oku("kategori")
        magaza = mongo_oku("magaza")
        urun = mongo_oku("urun")

    except Exception as e:

        st.error(
            f"MongoDB bağlantı hatası: {e}"
        )

        return

    # ------------------------------------------------------
    # 7.2 S3 akış verileri
    # ------------------------------------------------------

    top10 = pd.DataFrame()
    alarm = pd.DataFrame()
    son_batch = None

    try:

        top10, son_batch = son_batch_oku(
            f"z8/top10/{top10_run_id}/"
        )

    except Exception as e:

        st.error(
            f"Top10 S3 okuma hatası: {e}"
        )

    try:

        alarm = s3_parquet_oku(
            "z8/stok_alarm/1e95708c457f/alarm_1/"
        )

    except Exception as e:

        st.error(
            f"Stok alarmı S3 okuma hatası: {e}"
        )

    # ======================================================
    # 8. GENEL SATIS OZETI
    # ======================================================

    st.header("1. Genel Satış Özeti")

    if not genel.empty:

        satir = genel.iloc[0]

        satis_k = sutun_bul(
            genel,
            [
                "toplam_satis",
                "satis_tutari",
                "satis"
            ]
        )

        net_k = sutun_bul(
            genel,
            ["net_satis"]
        )

        kar_k = sutun_bul(
            genel,
            ["brut_kar"]
        )

        brut_kar = None

        if kar_k:

            brut_kar = satir[kar_k]

        elif "brut_kar" in kategori.columns:

            brut_kar = pd.to_numeric(
                kategori["brut_kar"],
                errors="coerce"
            ).sum(min_count=1)

        c1, c2, c3, c4 = st.columns(4)

        c1.metric(
            "Toplam Satış",
            para(satir[satis_k])
            if satis_k else "—"
        )

        c2.metric(
            "Net Satış",
            para(satir[net_k])
            if net_k else "—"
        )

        c3.metric(
            "Toplam Brüt Kâr",
            para(brut_kar)
            if brut_kar is not None else "—"
        )

        c4.metric(
            "Test Stok Alarmı",
            len(alarm) if not alarm.empty else "—"
        )

        if not kar_k and brut_kar is not None:

            st.caption(
                "Brüt kâr, kategori brüt kârlarının "
                "toplamından hesaplanmıştır."
            )

    else:

        st.warning(
            "Genel satış özeti bulunamadı."
        )

    st.divider()

    # ======================================================
    # 9. BATCH ANALIZLERI
    # ======================================================

    st.header("2. Batch Analizleri")

    st.caption(
        "Kaynak: Z5 Spark Batch sonuçları, "
        "Z6 MongoDB Serving Database."
    )

    b1, b2, b3 = st.columns(3)

    b1.metric("Ürün Sayısı", len(urun))
    b2.metric("Mağaza Sayısı", len(magaza))
    b3.metric("Kategori Sayısı", len(kategori))

    sol, sag = st.columns(2)

    # ------------------------------------------------------
    # 9.1 Gunluk net satis
    # ------------------------------------------------------

    with sol:

        st.subheader("Günlük Net Satış")

        if {"tarih", "net_satis"}.issubset(
            gunluk.columns
        ):

            gunluk = gunluk.copy()

            gunluk["tarih"] = pd.to_datetime(
                gunluk["tarih"]
            )

            fig = px.line(
                gunluk.sort_values("tarih"),
                x="tarih",
                y="net_satis",
                markers=True,
                labels={
                    "tarih": "Tarih",
                    "net_satis": "Net Satış (TL)"
                }
            )

            fig.update_layout(
                height=420,
                margin=dict(
                    l=20, r=20, t=20, b=20
                )
            )

            st.plotly_chart(
                fig,
                width="stretch",
                key="gunluk_satis"
            )

        else:

            st.dataframe(
                gunluk,
                hide_index=True
            )

    # ------------------------------------------------------
    # 9.2 Batch Top10 urun
    # ------------------------------------------------------

    with sag:

        st.subheader("Net Satışa Göre İlk 10 Ürün")

        if {"urun_id", "net_satis"}.issubset(
            urun.columns
        ):

            en_iyi = urun.nlargest(
                10, "net_satis"
            ).sort_values(
                "net_satis"
            ).copy()

            en_iyi["urun"] = (
                "Ürün "
                + en_iyi["urun_id"].astype(str)
            )

            fig = px.bar(
                en_iyi,
                x="net_satis",
                y="urun",
                orientation="h",
                color="net_satis",
                color_continuous_scale="Blues",
                labels={
                    "net_satis": "Net Satış (TL)",
                    "urun": "Ürün"
                }
            )

            fig.update_layout(
                height=420,
                margin=dict(
                    l=20, r=20, t=20, b=20
                )
            )

            st.plotly_chart(
                fig,
                width="stretch",
                key="batch_top10"
            )

        else:

            st.dataframe(
                urun.head(10),
                hide_index=True
            )

    sol2, sag2 = st.columns(2)

    # ------------------------------------------------------
    # 9.3 Kategori karliligi
    # ------------------------------------------------------

    with sol2:

        st.subheader("Kategori Kârlılığı")

        if {"kategori", "brut_kar"}.issubset(
            kategori.columns
        ):

            fig = px.bar(
                kategori.sort_values(
                    "brut_kar",
                    ascending=False
                ),
                x="kategori",
                y="brut_kar",
                color="kategori",
                labels={
                    "kategori": "Kategori",
                    "brut_kar": "Brüt Kâr (TL)"
                }
            )

            fig.update_layout(
                height=420,
                showlegend=False,
                margin=dict(
                    l=20, r=20, t=20, b=20
                )
            )

            st.plotly_chart(
                fig,
                width="stretch",
                key="kategori_kar"
            )

        else:

            st.dataframe(
                kategori,
                hide_index=True
            )

    # ------------------------------------------------------
    # 9.4 Magaza performansi
    # ------------------------------------------------------

    with sag2:

        st.subheader("Mağaza Performansı")

        if {"magaza_id", "net_satis"}.issubset(
            magaza.columns
        ):

            m = magaza.sort_values(
                "net_satis",
                ascending=False
            ).copy()

            m["magaza"] = (
                "Mağaza "
                + m["magaza_id"].astype(str)
            )

            fig = px.bar(
                m,
                x="magaza",
                y="net_satis",
                labels={
                    "magaza": "Mağaza",
                    "net_satis": "Net Satış (TL)"
                }
            )

            fig.update_layout(
                height=420,
                margin=dict(
                    l=20, r=20, t=20, b=20
                )
            )

            st.plotly_chart(
                fig,
                width="stretch",
                key="magaza_performans"
            )

        else:

            st.dataframe(
                magaza,
                hide_index=True
            )

    with st.expander("Kategori Detay Tablosu"):

        st.dataframe(
            kategori,
            hide_index=True,
            width="stretch"
        )

    with st.expander("Mağaza Detay Tablosu"):

        st.dataframe(
            magaza,
            hide_index=True,
            width="stretch"
        )

    st.divider()

    # ======================================================
    # 10. AKIS ISLEME SONUCLARI
    # ======================================================

    st.header("3. Akış İşleme Sonuçları")

    st.info(
        "Top10 sonuçları seçilen Spark çalışmasının "
        "son tamamlanan batch dosyasından okunur. "
        "Stok alarmları Z8 kontrollü testine aittir."
    )

    a1, a2, a3 = st.columns(3)

    a1.metric(
        "Son Tamamlanan Batch",
        son_batch if son_batch is not None else "—"
    )

    a2.metric(
        "Top10 Sonuç Satırı",
        len(top10)
    )

    a3.metric(
        "Panel Yenileme Aralığı",
        "10 saniye" if otomatik else "Manuel"
    )

    st.caption(
        f"Top10 Run ID: {top10_run_id} | "
        f"Son Batch: {son_batch}"
    )

    # ------------------------------------------------------
    # 10.1 Dakikalik Top10
    # ------------------------------------------------------

    st.subheader("Dakikalık Top 10 Ürün")

    if not top10.empty:

        gerekli = {
            "sira",
            "urun_id",
            "toplam_satis",
            "toplam_adet",
            "olay_sayisi",
            "pencere_baslangic"
        }

        if gerekli.issubset(top10.columns):

            pencereler = sorted(
                top10["pencere_baslangic"]
                .dropna()
                .unique()
            )

            if pencereler:

                son_pencere = pencereler[-1]

                t = top10[
                    top10["pencere_baslangic"]
                    == son_pencere
                ].sort_values("sira").copy()

            else:

                t = top10.sort_values(
                    "sira"
                ).copy()

            t["urun"] = (
                "Ürün "
                + t["urun_id"].astype(str)
            )

            st.caption(
                "Pencere başlangıcı: "
                + str(
                    t["pencere_baslangic"].iloc[0]
                )
                + " UTC"
            )

            t1, t2, t3 = st.columns(3)

            t1.metric(
                "Sıralanan Ürün",
                len(t)
            )

            t2.metric(
                "Top10 Satış Tutarı",
                para(t["toplam_satis"].sum())
            )

            t3.metric(
                "Top10 Olay Sayısı",
                int(t["olay_sayisi"].sum())
            )

            fig = px.bar(
                t.sort_values("toplam_satis"),
                x="toplam_satis",
                y="urun",
                orientation="h",
                color="toplam_satis",
                color_continuous_scale="Blues",
                labels={
                    "toplam_satis": "Satış Tutarı (TL)",
                    "urun": "Ürün"
                }
            )

            fig.update_layout(
                height=450,
                margin=dict(
                    l=20, r=20, t=20, b=20
                )
            )

            st.plotly_chart(
                fig,
                width="stretch",
                key="akis_top10"
            )

            st.dataframe(
                t[[
                    "sira",
                    "urun_id",
                    "toplam_satis",
                    "toplam_adet",
                    "olay_sayisi"
                ]],
                hide_index=True,
                width="stretch"
            )

            st.caption(
                "Son batch içindeki en yeni pencere "
                "gösterilmektedir. Watermark nedeniyle "
                "sıralama güncellenebilir."
            )

        else:

            st.warning(
                "Top10 sütunları beklenen şemayla "
                "eşleşmedi."
            )

            st.dataframe(
                top10,
                hide_index=True
            )

    else:

        st.warning(
            "Henüz tamamlanmış Top10 sonucu bulunamadı. "
            "Run ID ve Spark çıktısını kontrol ediniz."
        )

    st.divider()

    # ------------------------------------------------------
    # 10.2 Kritik stok alarmlari
    # ------------------------------------------------------

    st.subheader("🚨 Kritik Stok Alarmları")

    st.caption(
        "Kaynak: Z8 kontrollü stok alarmı testi. "
        "Run ID: 1e95708c457f | Kritik stok eşiği: 10"
    )

    if not alarm.empty:

        st.warning(
            f"{len(alarm)} ürün için test alarmı mevcut."
        )

        alarm_sutunlari = [
            "urun_id",
            "baslangic_stok",
            "guncel_stok",
            "kritik_stok",
            "alarm_gecikme_s"
        ]

        mevcut_sutunlar = [
            k for k in alarm_sutunlari
            if k in alarm.columns
        ]

        st.dataframe(
            alarm[mevcut_sutunlar].sort_values(
                "urun_id"
            ),
            hide_index=True,
width="stretch"        )

        if "alarm_gecikme_s" in alarm.columns:

            gecikme = float(
                alarm["alarm_gecikme_s"].max()
            )

            s1, s2 = st.columns(2)

            s1.metric(
                "Maksimum Ölçülen Alarm Gecikmesi",
                f"{gecikme:.3f} saniye"
            )

            s2.metric(
                "SLA Hedefi",
                "120 saniye"
            )

            st.progress(
                min(
                    max(gecikme / 120, 0.0),
                    1.0
                )
            )

            if gecikme <= 120:

                st.success(
                    "Kontrollü alarm testinde "
                    "120 saniye SLA hedefi sağlandı."
                )

            else:

                st.error(
                    "SLA sınırı aşıldı."
                )

            st.caption(
                "Ölçüm, Z8 testindeki Kafka zamanından "
                "alarm hesaplama anına kadar olan "
                "gecikmeyi temsil eder."
            )

    else:

        st.info(
            "Stok alarmı sonucu bulunamadı."
        )

    st.divider()

    # ======================================================
    # 11. VERI KAYNAKLARI VE TEKNIK BILGILER
    # ======================================================

    with st.expander(
        "Veri Kaynakları ve Teknik Bilgiler"
    ):

        st.markdown(
            """
**Batch veri kaynağı**

- MongoDB: `bsm461_satis`
- Koleksiyonlar: genel, gunluk, kategori, magaza, urun
- Kaynak format: Parquet
- Batch verileri Z5 ve Z6 sonuçlarından oluşur.

**Akış veri kaynağı**

- Apache Kafka
- Spark Structured Streaming
- S3: islenmis/z8/top10/
- Mikro-batch tetikleme süresi: 10 saniye
- Pencere süresi: 1 dakika
- Watermark: 2 dakika
- Dashboard yenileme süresi: 10 saniye

**SLA hedefleri**

- Akış sorusu cevap süresi: en fazla 120 saniye
- Servis sorgusu p99: en fazla 200 ms
- Geç veri kayıp sınırı: %0.1

**Sınırlamalar**

- Batch verileri yeni batch analizi ve MongoDB aktarımı
  yapıldığında değişir.
- Top10 verileri seçilen Spark çalışmasına aittir.
- Yalnızca tamamlanmış batch dosyaları okunur.
- Stok alarmları önceki kontrollü test sonuçlarıdır.
- Panel yenileme süresi uçtan uca gecikme garantisi değildir.
            """
        )

    st.caption(
        "BSM461 Büyük Veri Projesi | "
        "B211210552 | Satış Senaryosu | "
        "Z9 Dashboard"
    )


# ==========================================================
# 12. DASHBOARD CALISTIR
# ==========================================================

panel()
