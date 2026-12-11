# 3. Mimari: omurga şeması ve garanti tablosu (Z0)

> Son hâl (Adım 15). Kutulardaki sürümler kapsayıcı imajlarından ve `spark-defaults.conf`'tan okundu; MongoDB'nin
> sürümü `kanit/ortam.txt`'teki `dogrula.sh --tam` çıktısından. Her kararın gerekçesi ve ölçümü, yanında yazan bölümde.

## 3.1 Omurga şeması (doldurulmuş)

*Şekil 3.1 — Sistemimizin omurga şeması (ders omurgası, H04–H10 kapanış slaytları)*

```
 [Olay kaynağı]──────▶[Toplama]──────────▶[Günlük / Kuyruk]──────────▶[Akış işleme]───────────────▶[Servis deposu]──────▶[Sunum]
  200 sensör           Kafka üretici        Apache Kafka 4.0.0           Spark 3.5.3 Structured        MongoDB 7.0.48           Python pano
  araclar/uretici.py   istemcisi            (KRaft, tek düğüm)           Streaming · is/akis_iot.py    koleksiyonlar:           analiz/pano.py
  (Python 3.12)        confluent-kafka      konu `sensorler`             W = 8 dk (8.3)                uyarilar,                matplotlib 3.9.2
  200 olay/s (kart)    2.6.1                3 bölüm, anahtar sensor_id   Akış 1: 10 dk kayan, update   sensor_durum,            30 s'de bir PNG
                       acks=all +           RF = 1 (kit)                 Akış 2: 5 dk sabit, append    sensor_durum_gecmis      (9.3)
                       idempotent (6.4)     saklama 168 saat (kit)       checkpoint: yerel disk (8.6)  bileşik index (9.2)
      │                                                                    │        │   ▲
      │ (kitte: üretici --toplu modu, Kafka'dan geçmez — 3.3)              │        │   │ ortanca tablosu (168 satır,
      ▼                                                                    │        ▼   │ açılışta bir kez okunur)
 [Ham depolama]──────────────────────────────────────────▶[Toplu işleme]───┘   Delta: tablolar/iot/akis/…  ─────────────┐
  SeaweedFS 4.48 (S3 arayüzü, tek düğüm)                    Spark 3.5.3 + Delta Lake 3.2.1                               │
  s3://ham/iot/tarih=…/*.jsonl (JSON, 143,5 bayt/olay)      is/toplu_is.py: temizleme → join (sensorler.csv,             ▼
  s3://ham/boyut/iot/sensorler.csv (200 satır)               broadcast) → toplulaştırma → Delta (7. bölüm)       [Sunum: toplu grafikler]
                                                             s3://islenmis/iot/temiz/ (Parquet zstd, tarih=…/)    analiz/toplu_grafik.py
                                                             s3://tablolar/iot/{olaylar, toplu1_…, toplu2_…}      (Şekil 1–3, 10. bölüm)
```

Bileşen sürümleri (hepsi `docker-compose.yml` ve `spark-defaults.conf`'ta sabit):

*Tablo 3.1 — Bileşenler ve sürümleri*

| Kutu | Ürün · sürüm | Kitteki yeri | Neden bu bileşen (bölüm) |
|---|---|---|---|
| Olay kaynağı | kitin üreticisi `araclar/uretici.py`, Python 3.12, `--grup B211210088 --sablon iot` | `araclar` kapsayıcısı | Yönerge gereği; biz yazmadık |
| Toplama | Kafka üretici istemcisi, confluent-kafka 2.6.1, `acks=all`, idempotent | üreticinin içinde | Kayıp sınırı %1; onaylanmış ölçüm kaybolmamalı (6.4) |
| Günlük / kuyruk | Apache Kafka 4.0.0 (KRaft, ZooKeeper'sız) | `kafka` | Akış ve toplu aynı olayları farklı zamanda okur; yeniden oynatılabilirlik tam bir kezin ilk parçası (8.5) |
| Akış işleme | Apache Spark 3.5.3 Structured Streaming, spark-sql-kafka 3.5.3 | `spark` (`local[*]`) | Olay zamanı penceresi + watermark (8.3–8.4) |
| Servis deposu | MongoDB 7.0.48, pymongo 4.10.1 | `mongo` (`--profile servis`) | p99 9,0 ms ≤ 200 ms (9.2) |
| Sunum (canlı) | matplotlib 3.9.2 ile Python pano | `araclar` (`docker compose run`) | Kibana için ES gerekir, 5 GB belleğe sığmaz (9.3) |
| Ham depolama | SeaweedFS 4.48 (S3 arayüzü), hadoop-aws 3.3.4 (`s3a://`) | `s3` | Nesne deposu; `tarih=` bölümleme (5.2) |
| Toplu işleme | Apache Spark 3.5.3 + Delta Lake 3.2.1 (delta-spark_2.12) | `spark` | Join + toplulaştırma, atomik teslim (5.3, 7) |
| Sunum (toplu) | matplotlib 3.9.2, pandas 2.2.3 | `araclar` | İki toplu soru, üç grafik (10.3) |
| Ölçüm yardımcısı | DuckDB 1.1.3 | `araclar` | Servis alternatifi olarak ölçüldü, seçilmedi (9.2) |

Ortam: Windows 11 + Docker Desktop (WSL 2), Docker'a 5 GB bellek, Spark sürücüsü 1 GB (`spark-defaults.conf`).

## 3.2 Garanti tablosu

Üç soru her ok için (yönerge Z0): ① kaç kopya, ② sıra garantisi var mı, ③ ağ bölünürse ne olur. Her hücrede
önce **kitte** olan, sonra **üretimde** olması gereken yazıyor. "Denendi" yazan satırların kanıtı `kanit/` altında.

*Tablo 3.2 — Garanti tablosu (oklar Şekil 3.1'deki sırayla)*

| Ok | ① Kaç kopya? | ② Sıra garantisi | ③ Ağ bölünürse ne olur? |
|---|---|---|---|
| **Kaynak → Toplama** (sensör → üretici istemcisi) | Kit: 1 (olay yalnız üreticinin bellek tamponunda). Üretim: cihazda kalıcı tampon (yerel disk kuyruğu) | Üretici gönderim sırasını korur; idempotent üretici her bölüme sıra numarasıyla yazar | Üretici tamponlar ve yeniden dener. **Denendi:** Kafka 60 s durdu, kayıp 0 (`kanit/kirilma-akis.txt`). Tampon dolarsa ya da `delivery.timeout.ms` aşılırsa olay kaybolur (denenmedi) |
| **Toplama → Kuyruk** (üretici → Kafka) | Kit: **1** (RF = 1, tek düğüm). Üretim: **3**, `min.insync.replicas = 2`, `acks=all` (6.4) | **Yalnız bölüm içinde.** Anahtar `sensor_id` → bir sensörün bütün olayları tek bölümde, sıraları korunur (ölçüm: birden çok bölüme düşen sensör 0, `kanit/a1-kafka.txt`). Sensörler arası sıra yok | Kit: düğüm erişilemezse üretici bekler (denendi, kayıp 0). Üretim: ISR 2'nin altına düşerse yazma reddedilir → **C'yi A'ya tercih** (6.4). PACELC: PC/EC |
| **Kuyruk → Akış işleme** (Kafka → Spark) | Ofsetler Spark checkpoint'inde; kit: **1 kopya, yerel disk** (8.6). Üretim: kalıcı/çoğaltılmış disk ya da HDFS | Spark bölüm içi sırayla okur, ama sonuç **olay zamanına** göre pencerelenir: sıra gerekmez, W = 8 dk'dan geç gelen olay atılır (%0,65, 8.3) | Spark okuyamaz, bekler; bağlantı dönünce checkpoint'teki ofsetten sürer. **Denendi** (Kafka 60 s): kayıp 0, çift sayım 0 (314.509 ↔ 314.509, `kanit/a4-dogruluk-sensorler-kirilma.txt`). Teslim: **tam bir kez** (8.5) |
| **Akış işleme → Servis deposu** (Spark → MongoDB) | Kit: **1** (tek mongod). Üretim: **3 üyeli replika kümesi**, `w: majority` (6.4) | Anahtarlı upsert `(sensor_id, pencere_bas)`: aynı belge yeniden yazılırsa son yazan kazanır; yığınlar Spark'ta sıralı teslim edilir | Mongo erişilemezse yığın teslim edilmez, **iş hatayla durur**; açılınca checkpoint'ten sürer, kayıp yok. **Denendi** (K2, `kanit/kirilma-akis.txt`). Bedeli: kesinti boyunca uyarı yok (A'dan ödün). PACELC: PC/EC (birincilden okuma) |
| **Akış işleme → Delta** (Spark → `s3://tablolar/iot/akis/…`) | Kit: **1** (S3 tek düğüm). Üretim: nesne deposunun kendi çoğaltması (ör. 3 kopya ya da silme kodlaması) | Delta sürüm sırası; her yığın `txnVersion = yığın no` ile tek commit (8.5) | Yazma başarısız → yığın teslim edilmez, yeniden çalışınca aynı `txnVersion` ikinci kez yazılmaz. Okuyan yarım yığın görmez (5.3) |
| **Servis deposu → Sunum** (Mongo → pano) | Pano kopya tutmaz; son PNG diskte kalır | Yok; her 30 s anlık görüntü | Pano güncellenemez, son PNG eski kalır (denenmedi; Mongo durunca akış da durduğu için iki belirti birlikte görünür) |
| **Kaynak → Ham depolama** (üretici → S3) | Kit: **1** (SeaweedFS tek düğüm, çoğaltma yok, KIT_README §8). Üretim: 3 kopya | Gün dosyası içinde yazım sırası; sıra **gerekmez** (toplu sorular sırasız toplulaştırma) | Kit: yazma hata verir, üretici yeniden çalıştırılır (aynı grup kodu aynı veriyi üretir). **Kitin sadeleştirmesi:** ham veri Kafka'dan değil üreticinin toplu modundan gelir (3.3) |
| **Ham depolama → Toplu işleme** (S3 → Spark → Delta) | Kit: **1**. Üretim: 3 | Gerekmez | Spark okuma/yazma hatasıyla durur. Çıktı Delta olduğu için yarım yazma tabloyu bozmaz. **Denendi** (yarıda kesme, Tablo 5.3): Delta sağlam, çıplak Parquet okunamaz. Temiz tablo `overwrite` ile idempotent (6.2) |
| **Toplu işleme → Akış işleme** (temiz tablo → ortanca, stream-static join) | S3'teki tek kopya; akış açılışta 168 satırı belleğe alır | Gerekmez | Açılışta S3'e ulaşılamazsa akış işi başlamaz (kod incelemesi, denenmedi); çalışırken S3 giderse etkilemez (tablo bellekte) |

## 3.3 Kitin tek bilgisayar sadeleştirmeleri ve üretimde ne olmalı

*Tablo 3.3 — Sadeleştirmeler (KIT_README §8 ve bizim ek gözlemlerimiz)*

| Kitte | Riski (nerede gördük) | Üretimde |
|---|---|---|
| Kafka tek düğüm, RF = 1 | Disk kaybında onaylanmış olay da gider (11. bölüm K4) | 3 broker, RF = 3, `min.insync.replicas = 2`, `acks=all` |
| SeaweedFS (S3) tek düğüm, çoğaltma yok | Ham veri, temiz tablo ve Delta tek kopya | Bulut nesne deposu ya da çok düğümlü SeaweedFS, çoğaltma 3 |
| Spark `local[*]`, sürücü 1 GB | Tepe yükte akış geri düştü (K1); 410 MB metni tekilleştirmek belleğe sığmadı (10.2) | Ayrı sürücü + yürütücüler (küme), akış ve toplu için ayrı kaynak |
| Checkpoint kapsayıcının yerel diskinde | Kapsayıcı silinirse durum gider (8.6) | Kalıcı disk ya da HDFS (S3'te yığın süresi tetiği aştı, 8.6) |
| MongoDB tek düğüm, varsayılan yazma onayı | Mongo durunca akış durdu (K2) | 3 üyeli replika kümesi, `w: majority` |
| Ham veri Kafka'dan değil, üreticinin toplu modundan S3'e | Akış ve toplu iki ayrı veri; toplu sayılar tek üretimden (PROJE.md) | Kafka → S3 arşiv işi (ör. Kafka Connect S3 sink ya da akış işinin ham yazımı), ham 365 gün |
| Güvenlik kapalı (şifre, TLS yok), S3 anahtarı düz metin | Ağa açık makinede herkes yazabilir | TLS + kimlik doğrulama (Kafka SASL, Mongo kullanıcıları), gizli anahtar yönetimi |
| Kafka saklama 168 saat (varsayılan) | Akış işi 7 günden uzun durursa okunmamış olaylar silinir (H10, Tuzak Köşesi) | Saklama ≥ en uzun kesinti + yeniden oynatma süresi; ham arşiv S3'te |

*Alternatif: Elasticsearch + Kibana ile pano — kit README'sinin ölçümüne göre ES ve Kibana birlikte ≈ 2,3 GB ek bellek
ister ve kit 7 GB önerir; 5 GB'lık ortamımıza sığmadığı ve şablon 3'te arama zorunlu olmadığı için seçmedik (9.3).
Alternatif: Kafka yerine doğrudan S3'e yazmak — akış işi olayları saniyeler içinde göremez ve yeniden oynatma
(tam bir kezin ilk parçası) olmaz; bu yüzden seçmedik.*
