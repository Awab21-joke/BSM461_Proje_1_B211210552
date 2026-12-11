# BSM461 – Büyük Veri Dönem Projesi

## Satış, İade ve Stok Analiz Sistemi

**Grup kodu:** B211210552  
**Senaryo:** satis  
**Dönem:** 2026

## 1. Projenin Amacı

Bu projede bir mağaza zincirinin satış, iade ve stok hareketlerini işleyen bir büyük veri sistemi geliştirilmiştir.

Sistem, toplu veri işleme ve gerçek zamanlı akış işleme olmak üzere iki temel veri hattından oluşmaktadır.

Projenin temel amaçları:

- Satış ve iade olaylarının toplanması.
- Ham verilerin S3 uyumlu nesne deposunda saklanması.
- Kirli ve tekrar eden kayıtların temizlenmesi.
- Parquet sıkıştırma yöntemlerinin karşılaştırılması.
- Partition, skew, shuffle ve join optimizasyonlarının incelenmesi.
- Mağaza performansının ve kategori kârlılığının hesaplanması.
- Delta Lake ile işlem güvenliği ve zaman yolculuğunun incelenmesi.
- Kafka ve Spark Structured Streaming ile akış analizi.
- En çok satış yapan 10 ürünün belirlenmesi.
- Kritik stok seviyelerinin tespit edilmesi.
- MongoDB üzerinden düşük gecikmeli sorgulama.
- Streamlit ile sonuçların görselleştirilmesi.
- Sistem kesintilerinin etkisinin deneysel olarak incelenmesi.

## 2. Kullanılan Teknolojiler

| Teknoloji | Sürüm / Yapı | Kullanım amacı |
|---|---|---|
| Docker | 29.10.1 | Konteyner yönetimi |
| Docker Compose | v5.8.1 | Servis yönetimi |
| Apache Kafka | 4.0.0 | Olay akışı |
| Apache Spark | 3.5.3 | Toplu ve akış işleme |
| Scala | 2.12 | Spark altyapısı |
| Java | 17 | Spark çalışma ortamı |
| SeaweedFS | 4.48 | S3 uyumlu nesne deposu |
| MongoDB | 7.0 | Servis katmanı |
| Python | 3.13.0 (Windows) | Dashboard ve yardımcı araçlar |
| Delta Lake | Kit yapılandırması | Transaction log ve time travel |
| Streamlit | Python kütüphanesi | Dashboard |
| Plotly / Matplotlib | Python kütüphaneleri | Görselleştirme |
| Parquet | Sütun tabanlı format | Analitik depolama |

## 3. Senaryo Gereksinimleri

| Gereksinim | Değer |
|---|---:|
| Normal olay hızı | 200 olay/s |
| Tepe olay hızı | 800 olay/s |
| Uyarı süresi | En fazla 120 saniye |
| Geç veri oranı | %1 |
| Geç veri süresi | En fazla 2 dakika |
| Kabul edilen kayıp | En fazla %0,1 |
| Ham veri saklama hedefi | 30 gün |
| Servis sorgusu p99 | En fazla 200 ms |

Senaryo kartı `kanit/senaryo.txt` dosyasında bulunmaktadır.

## 4. Sistem Mimarisi

Toplu veri hattı:

Python Producer → S3 Ham JSON/CSV → Spark Batch → S3 Parquet → MongoDB → Streamlit

Akış veri hattı:

Python Producer → Kafka → Spark Structured Streaming → S3 Parquet → Streamlit

Spark Structured Streaming checkpoint bilgileri S3 üzerinde saklanmaktadır.

Delta Lake, tablo yönetimi, time travel ve atomicity deneylerinde kullanılmıştır.

MongoDB toplu analiz sonuçlarının servis katmanıdır. Akış sonuçları dashboard tarafından S3 üzerinden okunmaktadır.

## 5. Kurulum Gereksinimleri

- Docker Desktop veya Docker Engine.
- Docker Compose.
- Python 3.13 veya uyumlu Python ortamı.
- Windows PowerShell veya uyumlu terminal.
- En az 8 GB RAM; 16 GB önerilir.
- Docker için en az 5 GB bellek.
- En az 10 GB boş disk alanı; 20 GB önerilir.
- İlk kurulum için internet bağlantısı.

Komutlar proje kök dizininden çalıştırılmalıdır.

## 6. Servislerin Başlatılması

```powershell
docker compose --profile servis up -d
docker compose ps -a
```

Kafka ve S3 servislerinin healthy durumda olması beklenir.

`s3-kur` servisinin `Exited (0)` durumunda olması normaldir.

Mevcut konteynerler daha önce oluşturulmuşsa ve yalnızca durdurulmuşsa:

```powershell
docker compose --profile servis start
```

Ortam doğrulaması:

```powershell
docker compose exec -T araclar python araclar/dogrula.py
docker compose exec -T spark spark-submit is/dogrula_spark.py
```

Spark içerisinde boto3 bulunmuyorsa:

```powershell
docker compose exec -T spark python3 -m pip install boto3==1.35.54
```

Bu kurulum konteyner yeniden oluşturulduğunda tekrar gerekebilir.

## 7. Servis Adresleri

| Servis | Host adresi | Docker içi adres |
|---|---|---|
| Kafka | localhost:9092 | kafka:29092 |
| S3 | localhost:8333 | s3:8333 |
| MongoDB | localhost:27017 | mongo:27017 |
| Spark UI | localhost:4040 | spark:4040 |
| Streamlit | localhost:8501 | Host üzerinde |

S3 kovaları:

- ham
- islenmis
- tablolar

Spark UI yalnızca ilgili Spark uygulaması çalışırken erişilebilir.

## 8. Veri Üretimi

Senaryo kartı:

```powershell
docker compose exec -T araclar python araclar/senaryo.py --grup B211210552 --sablon satis
```

Toplu veri üretimi:

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B211210552 --sablon satis --toplu 100000 --gun 14
```

Proje deneylerinde 100.000 ham olay, 500 ürün, 20 mağaza ve 500 ürünlük başlangıç stok tablosu kullanılmıştır.

**Dikkat:** Toplu veri üreticisi mevcut ham veriyi değiştirebilir. Arşivlenmiş deney sonuçlarının korunması için yeniden üretim öncesinde yedek alınmalıdır. Üretim tarihi değiştiğinde tarih alanları da değişebilir.

Veri alanları:

- olay_zamani
- siparis_id
- magaza_id
- urun_id
- adet
- birim_fiyat
- tur

Olay türleri: satis, iade, stok_girisi.

Kafka bölümleme anahtarı: urun_id.

## 9. Toplu İşleme Deneyleri

Aşağıdaki işler gerekli giriş verileri oluşturulduktan sonra sırasıyla çalıştırılmalıdır.

### Z2 – Parquet ve sıkıştırma

```powershell
docker compose exec -T spark spark-submit is/parquet_karsilastirma.py
docker compose exec -T spark spark-submit is/parquet_ek_test.py
docker compose exec -T spark spark-submit is/parquet_pushdown.py
```

JSON, sıkıştırılmamış Parquet, Snappy, Zstd ve Gzip karşılaştırılmıştır.

Zstd deneyinde yaklaşık %93,17 alan tasarrufu elde edilmiştir.

### Z3 – Partition, skew ve temizleme

```powershell
docker compose exec -T spark spark-submit is/partition_skew.py
docker compose exec -T spark spark-submit is/veri_temizleme.py
```

100.000 ham kayıttan 201 kirli ve 195 tekrar kayıt ayrılmıştır. Temiz veri seti 99.604 kayıttan oluşmaktadır.

### Z4 – Dosya düzeni ve compaction

```powershell
docker compose exec -T spark spark-submit is/s3_dosya_duzeni.py
docker compose exec -T spark spark-submit is/s3_compaction.py
```

Compaction sonucunda dosya sayısı 140'tan 14'e düşürülmüştür.

### Z5 – Batch analizi ve join optimizasyonu

```powershell
docker compose exec -T spark spark-submit is/batch_analiz.py
docker compose exec -T spark spark-submit is/batch_explain.py
```

İki temel toplu analiz sorusu:

1. Mağazaların net satış performansı nedir?
2. Ürün kategorilerinin brüt kârlılığı nedir?

SortMergeJoin ve BroadcastHashJoin üçer kez ölçülmüştür.

| Yöntem | Ortalama süre |
|---|---:|
| SortMergeJoin | 0,605 s |
| BroadcastHashJoin | 0,370 s |

BroadcastHashJoin yaklaşık 1,634 kat hızlanma sağlamıştır.

Formatted explain çıktıları ve Spark UI ekran görüntüleri kanıt klasöründedir.

`batch_explain.py`, ekran görüntüsü alınabilmesi için ölçümlerden sonra 600 saniye beklemektedir.

### Z6 – MongoDB servis katmanı

```powershell
docker compose exec -T spark spark-submit is/servis_mongo.py
```

MongoDB veritabanı: `bsm461_satis`

Koleksiyonlar:

- genel
- magaza
- kategori
- urun
- gunluk

Toplam 543 belge oluşturulmuştur. Ölçülen servis sorgularının p99 değerleri 200 ms hedefinin altında kalmıştır.

### Z7 – Delta Lake

İlgili dosyalar:

- `is/delta_yonetimi.py`
- `is/atomicity_hazirlik.py`
- `is/atomicity_yazma.py`
- `is/atomicity_kontrol.py`
- `is/denetim_delta.py`

Delta Lake deneylerinde WRITE, UPDATE, MERGE, DELETE ve time travel işlemleri incelenmiştir.

Atomicity deneyinde Parquet ve Delta yazma işlemleri planlı olarak kesilmiştir.

Parquet tablosu kesinti sonrasında normal yöntemle okunamamıştır. Delta tablosunda önceki 100.000 kayıt ve version 0 korunmuştur.

Atomicity deneyinde kullanılan run ID: `392fa7e59408`.

Mevcut deneyin kontrolü:

```powershell
docker compose exec -T spark spark-submit is/atomicity_kontrol.py --format parquet
docker compose exec -T spark spark-submit is/atomicity_kontrol.py --format delta
```

Yeni atomicity deneyi için hazırlık kodunun ürettiği yeni run ID, yazma ve kontrol kodlarında güncellenmelidir.

Planlı kesinti kodu Spark ve Python süreçlerini sonlandırmaktadır. Bu deney diğer Spark işleri çalışırken yapılmamalıdır.

## 10. Akış İşleme – Z8

### Genel akış hattı

Birinci terminal:

```powershell
docker compose exec -T spark spark-submit is/akis_iskelet.py --sablon satis --cikti s3
```

İkinci terminal:

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B211210552 --sablon satis --hiz 200 --sure 60
```

Akış hattında veri doğrulama, tekrar kayıt kontrolü, pencereleme ve watermark kullanılmaktadır.

### Performans deneyleri

Birinci terminal:

```powershell
docker compose exec -T spark spark-submit is/akis_performans.py --sure 300
```

Spark sorgusu hazır olduktan sonra ikinci terminalde normal yük üretimi:

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B211210552 --sablon satis --hiz 200 --sure 60 --tekrar-orani 0 --kirli-orani 0 --gec-orani 0
```

Tepe yük deneyi ayrı bir Spark çalıştırmasıyla yapılır:

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B211210552 --sablon satis --hiz 800 --sure 60 --tekrar-orani 0 --kirli-orani 0 --gec-orani 0
```

| Metrik | Normal yük | Tepe yük |
|---|---:|---:|
| Girdi olay sayısı | 12.000 | 48.000 |
| Ağırlıklı işleme hızı | 270,76 olay/s | 903,39 olay/s |
| Son lag | 0 | 0 |

Bu değerler yerel deney sonuçlarıdır; kesin maksimum sistem kapasitesi değildir.

### Watermark deneyleri

İlgili dosyalar:

- `is/akis_watermark_test.py`
- `is/watermark_kontrol_01.py`
- `is/watermark_kontrol_30.py`

Bir dakikalık pencere ve iki dakikalık watermark kullanılmıştır.

%1 ve %30 geç veri parametreleriyle ayrı Kafka konularında 36.000'er olay üretilmiştir.

| Metrik | %1 | %30 |
|---|---:|---:|
| Üretilen normal olay | 36.000 | 36.000 |
| Son çıktı olay sayısı | 36.000 | 36.000 |
| Gözlenen kayıp | %0 | %0 |

Son pencerelerin kapanması için iki yapay watermark ilerletme olayı kullanılmıştır. Bu olaylar çıktı olay sayısına dahil edilmemiştir.

Gerçekleşen geç olay oranı ayrıca ölçülmemiştir; %1 ve %30 üretici parametreleridir.

### Akış sorusu 1 – En çok satış yapan 10 ürün

```powershell
docker compose exec -T spark spark-submit is/akis_top10.py --konu satislar-top10 --sure 600
```

Kontrollü deneyde 12 ürün olayı gönderilmiş ve doğru 10 ürün sıralanmıştır.

Ölçülen gecikme: 20,865 saniye.

Kontrol dosyası: `is/top10_kontrol.py`.

### Akış sorusu 2 – Kritik stok alarmı

```powershell
docker compose exec -T spark spark-submit is/akis_stok_alarm.py --konu satislar-stok-alarm --esik 10 --sure 600
```

Kritik stok eşiği proje kapsamında 10 adet olarak seçilmiştir.

Kontrollü deneyde üç ürünün stok seviyesi 5 adede düşürülmüş ve üç alarm oluşturulmuştur.

Ölçülen maksimum olay gecikmesi: 21,680 saniye.

Kontrol dosyası: `is/stok_alarm_kontrol.py`.

Alarm gecikmesine son alarm dosyasının yazılması dahil değildir.

### Kafka deney konuları

| Konu | Kullanım |
|---|---|
| satislar | Genel akış ve performans |
| satislar-wm01 | %1 geç veri |
| satislar-wm30 | %30 geç veri |
| satislar-top10 | Top10 |
| satislar-stok-alarm | Kritik stok |
| satislar-dashboard | Dashboard |
| satislar-kirilma | Kesinti deneyi |

Deney konuları üç partition ve replication factor 1 ile oluşturulmuştur.

Yeni deneylerde ayrı Kafka konuları kullanılması önerilir. Mevcut konularda geçmiş olaylar bulunabilir.

## 11. Dashboard – Z9

Dashboard Windows üzerinde çalışmaktadır.

Gerekli Python kütüphaneleri:

```powershell
python -m pip install streamlit pandas plotly boto3 pymongo pyarrow matplotlib
```

Dashboard başlatma:

```powershell
python -m streamlit run is/dashboard.py
```

Tarayıcı adresi:

http://localhost:8501

Dashboard özellikleri:

- Toplam satış, net satış ve brüt kâr.
- Günlük satış grafikleri.
- Mağaza performansı.
- Kategori kârlılığı.
- Top10 ürün sıralaması.
- Kritik stok alarmı sonuçları.
- 10 saniyelik otomatik yenileme.

Toplu sonuçlar MongoDB'den, akış sonuçları S3 Parquet dosyalarından okunmaktadır.

Top10 run ID, dashboard üzerinden seçilebilir.

Dashboard deneyinde kullanılan run ID: `c64e4e899327`.

Kritik stok alarmı paneli mevcut kontrollü deneyin kayıtlı sonucunu göstermektedir.

## 12. Veri Kalitesi ve KVKK – Z10

```powershell
docker compose exec -T spark spark-submit is/veri_kalitesi.py
python -X utf8 is/batch_grafikler.py
```

| Metrik | Sonuç |
|---|---:|
| Ham kayıt | 100.000 |
| Kirli kayıt | 201 |
| Tekrar kayıt | 195 |
| Temiz kayıt | 99.604 |
| Temiz veri oranı | %99,604 |

Oluşturulan grafikler:

- `kanit/Z10_magaza_performansi.png`
- `kanit/Z10_kategori_karliligi.png`

KVKK değerlendirmesi `kanit/Z10_KVKK.txt` dosyasındadır.

Projede sentetik veri kullanılmıştır. Gerçek müşteri adı, telefon numarası veya ödeme bilgisi kullanılmamıştır.

## 13. Kırılma Deneyi – Z11

Kafka kesintisi ayrı bir deney konusu üzerinde gerçekleştirilmiştir.

İlgili dosyalar:

- `is/akis_watermark_test.py`
- `is/kirilma_kontrol.py`
- `kanit/kirilma-deneyi.txt`

Deney sırasında Kafka durdurulmuş, 30 saniye beklenmiş ve yeniden başlatılmıştır.

Stop/start komut dizisinin ölçülen toplam süresi yaklaşık 37,41 saniyedir. Bu değer kesin servis kesinti süresi değildir.

| Metrik | Sonuç |
|---|---:|
| Üretici olay sayısı | 60.000 |
| Spark girdi sayısı | 60.000 |
| Son çıktı olay sayısı | 60.000 |
| Son lag | 0 |
| Maksimum batch süresi | 59,166 s |
| Gözlenen kayıp | %0 |

Son çıktı sayısı watermark ilerletme olayları gönderildikten sonra doğrulanmıştır.

Bu deney kalıcı broker kaybına karşı dayanıklılığı veya genel exactly-once garantisini kanıtlamaz.

## 14. Genel Proje Sonuçları

| Metrik | Sonuç |
|---|---:|
| Ham veri boyutu | 14,68 MiB |
| Temiz kayıt sayısı | 99.604 |
| Zstd alan tasarrufu | %93,17 |
| Compaction dosya azalması | %90 |
| Join hızlanması | 1,634x |
| MongoDB belge sayısı | 543 |
| Net satış | 265.644.484,81 TL |
| Brüt kâr | 97.910.161,77 TL |
| Watermark deneylerinde gözlenen kayıp | %0 |
| Kafka kesinti deneyinde gözlenen kayıp | %0 |

Tüm parasal değerler sentetik veri setinden hesaplanmıştır.

## 15. Proje Dosyaları

| Dosya / klasör | Açıklama |
|---|---|
| docker-compose.yml | Servis yapılandırması |
| spark-defaults.conf | Spark yapılandırması |
| log4j2.properties | Spark log ayarları |
| araclar/ | Veri üretici ve yardımcı araçlar |
| is/ | Spark, analiz ve dashboard kodları |
| kanit/ | Deney çıktıları ve ekran görüntüleri |
| README_KIT.md | Başlangıç kitinin orijinal açıklaması |
| README.md | Projeye özel çalışma kılavuzu |

## 16. Kanıt Dosyaları

Temel teslim kanıtları:

- `kanit/ortam.png`
- `kanit/senaryo.txt`
- `kanit/olcumler.csv`
- `kanit/explain-Z2-pushdown.txt`
- `kanit/explain-Z5-join.txt`
- `kanit/spark-ui-*.png`
- `kanit/kirilma-deneyi.txt`

`olcumler.csv` dosyasında 111 ölçüm, senaryo hedefi ve hesaplanmış gösterge bulunmaktadır.

Her ölçüm ilgili kanıt dosyasıyla ilişkilendirilmiştir.

Diğer deney çıktıları Z1–Z11 görev numaralarıyla saklanmaktadır.

## 17. Sistemin Sınırlılıkları

- Kafka tek broker ve replication factor 1 ile çalışmaktadır.
- SeaweedFS tek düğümlüdür.
- Spark local çalışma ortamındadır.
- MongoDB tek düğümlüdür.
- Üretim ortamına uygun TLS ve erişim güvenliği uygulanmamıştır.
- 30 günlük ham veri saklama süresi bir senaryo hedefidir; otomatik saklama politikası doğrulanmamıştır.
- 10x ve 100x kapasite değerleri teorik hesaplamalardır.
- Top10 uygulamasındaki driver belleği üzerinde tutulan sıralama durumu kalıcı değildir.
- Top10 sıralamaları pencere kapanana kadar değişebilir.
- Dashboard yenileme aralığı uçtan uca gecikme garantisi değildir.
- Dashboard backlog deneyinde 120 saniyelik SLA aşılmıştır.
- Atomicity deneylerinde iki formatın aynı iç yazma aşamasında kesildiği doğrulanmamıştır.
- Bazı kontrol dosyalarında geçmiş deneylere ait sabit run ID değerleri bulunmaktadır.
- Yeni deneyler için ilgili run ID ve çıktı yolları güncellenmelidir.
- Deneyler yerel Docker ortamında yapılmıştır. Sonuçlar doğrudan üretim kümelerine genellenemez.

## 18. Güvenli Durdurma ve Veri Koruma

Servisleri durdurmak için:

```powershell
docker compose --profile servis stop
```

Tekrar başlatmak için:

```powershell
docker compose --profile servis start
```

**Önemli:** Mevcut ortamda Kafka loglarının `/tmp/kafka-logs` altında konteyner dosya sisteminde bulunduğu gözlenmiştir.

Bu nedenle `docker compose down`, konteynerin yeniden oluşturulması veya silinmesi Kafka verilerinin kaybına neden olabilir.

`docker compose down -v` komutu kalıcı volume verilerini de silebilir.

Yedek alınmadan bu komutlar kullanılmamalıdır.

GitHub deposundaki kaynak kodlar ve kanıt dosyaları, Docker konteynerlerinde bulunan bütün verilerin yedeği değildir.

## 19. Yapay Zekâ Kullanım Beyanı

Projenin geliştirilmesi sırasında OpenAI ChatGPT kullanılmıştır.

Yapay zekâ desteği alınan çalışmalar:

- Python ve Spark kodlarının hazırlanması.
- Hata ayıklama ve kod düzenleme.
- Docker ve PowerShell komutlarının hazırlanması.
- Deney tasarımlarının geliştirilmesi.
- Sistem mimarisi ve optimizasyon seçeneklerinin değerlendirilmesi.
- Deney çıktılarının yorumlanması.
- Dashboard geliştirme.
- Teknik dokümantasyon ve README hazırlanması.

Deney komutları proje ortamında grup üyesi tarafından çalıştırılmış, gerçek çıktılar kanıt dosyalarına kaydedilmiştir.

Yapay zekâ tarafından önerilen kodların ve teknik açıklamaların doğruluğunun kontrol edilmesi, proje sonuçlarının anlaşılması ve savunulması grup üyelerinin sorumluluğundadır.

## 20. Kaynaklar

- Apache Spark: https://spark.apache.org/docs/
- Apache Kafka: https://kafka.apache.org/documentation/
- Delta Lake: https://docs.delta.io/
- MongoDB: https://www.mongodb.com/docs/
- SeaweedFS: https://github.com/seaweedfs/seaweedfs
- Streamlit: https://docs.streamlit.io/
- Apache Parquet: https://parquet.apache.org/
- BSM461 dönem projesi yönergesi ve başlangıç kiti.