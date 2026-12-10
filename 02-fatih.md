# 02 — Fatih · Akış + servis

> Devam eden kişi için: önce `PROJE.md`, sonra bu dosya. Sıradaki iş "İş planı" tablosunda ilk ⬜ satır.
> Son güncelleme: 2026-12-10

## Sorumluluk

| Bileşen | Puan | Ne teslim edilir | Rapor parçası | Kanıt |
|---|---|---|---|---|
| Z8 akış işleme | 10 | iki akış sorusu, watermark ölçümü, tekrar ve teslim garantisi | `rapor/08-akis.md` | `kanit/a*-*.txt`, `kanit/olcumler-fatih.csv` |
| Z3 akış tarafı | (7'nin yarısı) | Kafka bölüm sayısı/anahtarı, çoğaltma, CAP/PACELC, idempotentlik | `rapor/06-bolumleme-toplu.md`'ye ek (6.3–6.5) | `kanit/a1-kafka.txt` |
| Z6 servis deposu | 4 | MongoDB'de son durum + uyarılar, p99 ≤ 200 ms ölçümü | `rapor/09-servis-pano.md` | `kanit/a5-servis.txt` |
| Z9 pano | 3 | Python grafiğiyle canlı pano (ES/Kibana yok) | `rapor/09-servis-pano.md` | `kanit/pano-*.png` |
| Ortak tanımlar | — | anomali + susan sensör tanımı `PROJE.md`'ye | — | — |
| Z11 / Z0 katkısı | (birlikte) | akış hattının kırılma deneyleri, şemadaki akış kutuları | Ayberk birleştirir | `kanit/kirilma-akis.txt` |

## Veriden bilinenler (grup B211210088, `araclar/grup.py` + Sude'nin ölçümleri)

- Akışta her olay rastgele bir sensörden gelir: `--hiz H` ile sensör başına saniyede H/200 olay.
  `--hiz 200` (senaryo ortalaması) → sensör başına **5 dk'da ≈ 300 olay**.
- **Susan sensörler** (19'un katları, 10 sensör): her saat kendi 5 dakikalık diliminde **hiç** olay göndermez.
  Dilim saatin `dakika // 5`'ine bağlı, yani Spark'ın 5 dk sabit penceresiyle **birebir hizalı** → o pencerede sayı 0.
- **Kaybeden sensörler** (31'in katları, 6 sensör): olayların %36'sını rastgele kaybeder → pencerede beklenenin ≈ %64'ü.
- **Arızalı grup** sensor-181…190 (TX-200): günde bir saat olayların %50'si anomali. Diğerleri %0,3.
  Anomali olayında üretici **hem** titreşimi (1,5–4,0) **hem** sıcaklığı (+15–40 °C) bozar.
- **Geç veri:** olayların %5'i `olay_zamani`'na göre 30–600 s (düzgün dağılım) geç gelir.
- **Tekrar:** %0,2 olay aynı değerle iki kez Kafka'ya yazılır (üretici idempotent, ama bu uygulama düzeyi tekrar).
- **Kirli:** %0,2 kayıtta eksik/boş alan (Sude'nin toplu kararıyla aynı: `sensor_id` yoksa at/karantina, bölge boyuttan).
- Kafka konusu `sensorler`, kitte varsayılan **3 bölüm, tek kopya**. `sensor_id` sıcak anahtar değil (en çok ÷ ortanca 1,027).

## Senaryo kartının akışa dayattıkları (asıl çatışma)

| Koşul | Değer | Sonuç |
|---|---|---|
| Uyarı süresi | ≤ 600 s | sonuç pencere kapanmadan çıkmalı → Akış 1 **update** modu |
| Geç veri | %5, ≤ 10 dk | watermark ≥ 10 dk olursa geç olay kaybı 0 |
| Kayıp sınırı | ≤ %1 | atılan geç olay ≤ %1 → watermark **≥ ≈ 8,1 dk** (hesap: 0,05 × (600 − W)/570 ≤ 0,01) |

Akış 2 (susan sensör) için çatışma gerçek: "0 olay" ancak pencere kapanınca kesinleşir → gecikme = 5 dk pencere + W.
W = 5 dk ile 600 s'ye sığar ama hesapla ≈ %2,6 geç olay atılır (sınır %1); W = 8,1 dk ile kayıp sınırı tutar ama
uyarı ≈ 790 s'ye çıkar. **Hangisinden ödün verdiğimizi ölçerek seçeceğiz** (aşağıda a3). Karar (a3 ölçümü): susan sensörde
kayıp sınırını koru (W = 8 dk, ölçülen kayıp %0,64), uyarı süresinden ödün ver (susan sonucu ≈ 780 s); gerekçe: "susma" sonucu yanlış alarm üretmemeli,
geç gelen olayın sayılmaması bir sensörü haksız yere "susan" gösterir.

## Kararlar (öneri → ölçümle kesinleşir)

1. **Ortak anomali tanımı:** Sude'nin önerisi korunur (`titresim > 1,0` YA DA `sicaklik > bölge×saat ortancası + 10 °C`).
   Akış bunu stream-static join ile uygular: `toplu_is.py` ortanca tablosunu bir kez Delta'ya yazar
   (`s3a://tablolar/iot/bolge_saat_ortanca`, 168 satır), akış onu broadcast ederek okur. Böylece iki hat aynı şeyi
   "anomali" sayar ve Sude'nin sayıları değişmez. *Alternatif: yalnız titreşim — veride iki koşul aynı olayları
   buluyor (sıcaklık koşulu yalnız titreşimi boş 5 satır ekliyor), ama tanımı değiştirmek 5., 7. bölüm sayılarını
   yeniden üretmeyi gerektirir.*
2. **Susan sensör:** 5 dk sabit pencerede `olay = 0` → **susan**; `0 < olay < 0,8 × beklenen` → **kayıplı**.
   Beklenen = o pencerede bütün sensörlerin ortanca sayısı (hıza bağlı sabit yazmamak için). Sayısı 0 olan sensör
   akışta satır üretmez → sensör listesiyle (`sensorler.csv`, 200 satır) left join ile 0'lar üretilir.
3. **Akış 1 (eşik):** 10 dk pencere, 1 dk kaydırma; anahtar `sensor_id`; update modu, tetik 30 s.
   Çıktı: anomali sayısı > 0 olan (sensör, pencere) satırları → Mongo `uyarilar` + Delta.
4. **Tekrarlar:** `dropDuplicatesWithinWatermark(bütün alanlar)` (Spark 3.5). Sayım tekrardan etkilenmez; ölçülecek.
5. **Teslim garantisi:** Kafka kaynağı tekrar oynatılabilir + checkpoint + Delta sink (idempotent yığın teslimi)
   → çıktı tablosunda **tam bir kez** (`foreachBatch` içinde Delta'ya `txnAppId` + `txnVersion = yığın no` ile ekleme:
   yeniden oynatılan yığın Delta'ya ikinci kez yazılmaz). Mongo'ya `(sensor_id, pencere_bas)` anahtarlı **upsert**
   → yeniden oynatılan yığın aynı belgeyi yeniden yazar (etkisi bir kez). `startingOffsets = earliest` + checkpoint:
   ilk açılışta baştan, yeniden başlatmada kalınan yerden.
6. **Kafka bölüm sayısı:** kart tepe yükü 400 olay/s × 143,5 bayt ≈ 57 KB/s; tek bölüm bile yeter. Karar
   yük değil **paralellik** üzerinden: Spark tüketici görev sayısı = bölüm sayısı. 3 (kit) ile 6'yı ölçüp karşılaştır
   (gecikme, yığın süresi). Anahtar `sensor_id`: sensör başına sıra korunur, ölçülmüş dağılım dengeli.
7. **Çoğaltma / CAP:** kitte RF=1 (tek düğüm ölürse veri gider). Üretim önerisi RF=3, `min.insync.replicas=2`,
   `acks=all` → bir düğüm kaybında yazma sürer, iki düğüm kaybında durur (C'yi A'ya tercih). PACELC: Kafka PC/EC,
   Mongo (tek düğüm, varsayılan yazma onayı) PC/EL. Ölçüm: `--acks 0|1|all` ile gönderim hızı (a2).
8. **Servis deposu:** MongoDB (kitte hazır, `--profile servis`). Koleksiyonlar: `sensor_durum` (sensör başına son
   pencere, 200 belge) ve `uyarilar`. Sorgular: "sensörün son durumu", "son 10 dk uyarıları". Index'li ↔ index'siz
   p99 ölçülür (1.000 sorgu). *Alternatif: DuckDB ile S3'teki Delta/Parquet'i sorgulamak — p99'u ölçüp
   200 ms ile karşılaştır; tahminen nesne deposu gidiş-dönüşü yüzünden yüksek.*
9. **Pano:** Python (matplotlib) betiği Mongo'dan okur, 30 s'de bir PNG/HTML yeniler: susan/kayıplı sensör tablosu,
   son 1 saatin anomali sayısı. ES/Kibana açılmaz (5 GB RAM). *Alternatif: Kibana — ES zorunlu, bellek yetmiyor.*

## İş planı

Hepsi `docker compose exec …` ile; her ölçüm `kanit/olcumler-fatih.csv`'ye (`tarih,kisi,bilesen,ne,deger,birim,tekrar,komut,not`).

| # | Gün | İş | Çıktı | Durum |
|---|---|---|---|---|
| 0 | Cmt 6 | `docker compose up -d` + doğrulama, `kanit/ortam.png` (A.3 eksiği) | `kanit/ortam.png`, `kanit/ortam.txt` | ✅ |
| 1 | Cmt 6 | Ortak tanımları `PROJE.md`'ye yaz (karar 1–2), Sude/Ayberk'e haber | `PROJE.md` | ✅ |
| 2 | Cmt 6 | ~~`toplu_is.py`'ye ortanca tablosu~~ → akış ortancayı temiz tablodan kendisi hesaplıyor (Sude'nin koduna dokunulmadı) | `is/akis_iot.py` | ✅ |
| 3 | Cmt 6 | **a1** Kafka: konuyu 6 bölümle yeniden kur ↔ 3; bölüm başına mesaj sayısı (dengesizlik), anahtar kontrolü | `is/a1_kafka.py`, `kanit/a1-kafka.txt` | ✅ |
| 4 | Paz 7 | **a2** üretici: `--acks 0/1/all` gönderim hızı ve kayıp; idempotent açık/kapalı | `kanit/a2-acks.txt` | ✅ |
| 5 | Paz 7 | **akış işi** `is/akis_iot.py`: temizleme, tekilleştirme, anomali join, Akış 1 + Akış 2, Delta + Mongo çıktı | `is/akis_iot.py` | ✅ |
| 6 | Paz 7 | **a3** watermark deneyi: W = 2, 5, 8, 10 dk → atılan geç olay oranı (Spark `numRowsDroppedByWatermark`) ve uyarı gecikmesi | `kanit/a3-watermark.txt` | ✅ |
| 7 | Pzt 8 | **a4** doğruluk: akışın susan/kayıplı/arızalı sensör listesi toplu sonuçla (Tablo 7.4) aynı mı; tekrar etkisi | `kanit/a4-dogruluk.txt` | ✅ |
| 8 | Pzt 8 | **a5** servis: Mongo p99 (index ↔ yok) ve DuckDB p99 | `is/a5_servis.py`, `kanit/a5-servis.txt` | ✅ |
| 9 | Pzt 8 | **pano** betiği + ekran görüntüsü | `analiz/pano.py`, `kanit/pano-*.png` | ✅ |
| 10 | Pzt 8 | **kırılma** (Z11 girdisi): `--hiz 400` tepe yük (yığın süresi tetik aralığını aşıyor mu), akış işini öldür → checkpoint'ten devam (çift sayım var mı), Kafka'yı durdur/başlat, Mongo'yu durdur | `kanit/kirilma-akis.txt` | ✅ |
| 11 | Sal 8 | Rapor parçaları: `08-akis.md`, `06`'ya 6.3–6.5, `09-servis-pano.md`; README → 5. bölüm komutları | `rapor/`, `README.md` | ✅ |
| 12 | Çar 9 | Gün 5: tek makinede uçtan uca, sayıları güncelle (a1, a3, a4 ≈ 37 dk veriyle yeniden alındı) | — | ✅ |

Commit planı: az ve sade — (1) tanımlar + Sude review düzeltmeleri, (2) akış işi + deneyler, (3) servis + pano + rapor.

## Ölçülecekler (rapordaki her sayı buradan)

- a1: bölüm başına mesaj, en dolu ÷ ortalama (3 ve 6 bölüm)
- a2: acks 0/1/all için olay/s ve teslim edilen ÷ gönderilen
- a3: her W için atılan geç olay %, pencere sonucunun olay zamanından gecikmesi (s), durum belleği (state rows)
- a4: akıştaki susan/kayıplı/arızalı listeleri ↔ toplu; tekrarlı ↔ tekilleştirilmiş sayım farkı
- a5: p50/p95/p99 (ms), 1.000 sorgu, ısınma turu sonrası
- kırılma: tepe yükte yığın süresi ↔ tetik; yeniden başlatmada kayıp/çift sayım

## Savunacağım sorular (herkes çalışır)

1. Watermark'ı neden W seçtin? → a3 tablosu; kayıp sınırı ↔ uyarı süresi ödünleşimi.
2. Neden update modu? Append olsaydı ne olurdu? → append'de sonuç pencere + W sonra çıkar, 600 s'yi aşar.
3. Tekrarlar sayımı bozuyor mu, nasıl önledin? → a4; `dropDuplicatesWithinWatermark`.
4. Teslim garantin ne? İş çökerse? → checkpoint + Delta tam bir kez; Mongo upsert idempotent; kırılma deneyi.
5. Kafka neden N bölüm, anahtar neden `sensor_id`? → a1; sıra sensör başına korunur, sıcak anahtar yok.
6. Tek düğüm Kafka öldüğünde ne olur? Üretimde? → RF=3, min.insync=2, CAP/PACELC.
7. Servis deposu neden Mongo? p99? → a5; DuckDB alternatifi.
8. Susan sensörü nasıl buluyorsun, 0 olayı olan sensör akışta hiç satır üretmezken? → sensör listesiyle left join.
