# 11. Bu sistem nerede kırılır? (Z11)

Bu bölüm, üç hattın kırılma deneylerini tek yerde toplar. Kırılma noktalarını derslerin Tuzak Köşesi tablolarından
(H04, H05, H08, H09, H10) ve kendi ölçümlerimizden çıkardık. Denenenlerin kanıtı `kanit/` altında. Sayıların hepsi
`kanit/olcumler.csv`'de (`analiz/z11_kayit.py` kanıt dosyalarındaki sayıları kaynağıyla kaydeder). Yedi deney
gerçekten yapıldı (K1–K7); K5 (geç veri patlaması) teslim günü eklendi. Kalanlar ölçümle desteklenen ya da
yalnız akıl yürütmeyle bulunan kırılma noktalarıdır. Hangisi hangisi, tabloda yazıyor.

## 11.1 Kırılma tablosu

*Tablo 11.1 — Kırılma noktaları (yönergedeki Z11 biçimi + "denendi mi")*

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi — neye bakınca görürüz? | Ne yaparız? | Durum · kanıt |
|---|---|---|---|---|---|
| K1 | **Akış işinin yazma tarafı** (`foreachBatch`: Delta + Mongo) | Kartın tepe yükü, 400 olay/s | Spark ilerleme kaydında yığın süresi tetiği (30 s) aşıyor: Akış 1 ortanca 23,9 s, en çok 75,5 s. İş geri düşüyor, uyarı gecikmesi büyüyor | Akış 1'in tetiği 60 s (uyarı yine ≪ 600 s); uyarıları Delta'ya seyrek, yalnız Mongo'ya sık yazmak; Delta `OPTIMIZE`; üretimde Spark kümesi (4.4) | **Denendi** · `kanit/kirilma-akis.txt` |
| K2 | **Akış işinin çökmesi** | `kill -9` (kapanış kodu çalışmaz) | Yarım yığın: `offsets/6` yazılmış, `commits/5`'te kalmış | Checkpoint'ten devam; yarım yığın aynı ofsetlerle yeniden işlenir, Delta `txnVersion` ve Mongo upsert çift yazmayı engeller. Sonuç: 314.509 ↔ 314.509 olay, **0 fark** | **Denendi** · `kanit/kirilma-akis.txt`, `kanit/a4-dogruluk-sensorler-kirilma.txt` |
| K3 | **Servis deposu (tek Mongo)** | `docker compose stop mongo` | Akış işi hata verip duruyor; yeni uyarı ve sensör durumu yazılmıyor; pano eski kalıyor | Kayıp yok (yığın teslim edilmedi, Mongo açılınca checkpoint'ten sürdü). Bedeli: kesinti boyunca uyarı yok. Üretimde 3 üyeli replika kümesi; ya da Delta'yı doğruluk kaynağı yapıp Mongo yazımını ayrı bir sorguya almak (Mongo durunca Delta yazımı sürer) | **Denendi** · `kanit/kirilma-akis.txt` (K2 satırı) |
| K4 | **Tek Kafka düğümü, tek kopya** | `docker compose stop kafka` (≈ 60 s) | Üretici bekletip yeniden gönderiyor, akış işi bekliyor; sonra konuda 496.710 tekil mesaj = üreticinin gönderdiği 496.710 → **kayıp 0** | Bu sonuç yalnız disk sağlam kaldığı için böyle: RF = 1'de disk kaybı onaylanmış veriyi de götürür (denenmedi, KIT_README §8). Üretimde 3 broker, RF = 3, `min.insync.replicas = 2` (H10 Tuzak Köşesi; 6.4) | **Denendi** (kesinti) · `kanit/kirilma-akis.txt`, `kanit/a1-kafka-kirilma.txt` |
| K5 | **Geç veri patlaması** (bağlantı kopukluğu) | Geç olay oranı %5 → %30 (`--gec-orani 0.3`) | `numRowsDroppedByWatermark` artıyor: W = 8 dk'da atılan olay %0,62'den **%3,80**'e çıktı, kart sınırı (%1) aşıldı. Sensörler haksız yere "kayıplı/susan" görünebilir | W'yi büyütmek (W = 10 dk'da atılan %0) susan uyarısını 900 s'ye geciktirir ve durumu büyütür (8.3). Asıl çözüm: geç olayları ayrı bir yan çıktıya yazıp toplu hatta düzeltmek; geç oranını panoda izleyip eşik aşılınca alarm | **Denendi** · `kanit/kirilma-deneyi-gec-orani.txt` |
| K6 | **Toplu yazmanın yarıda kalması** (S3'te atomik yeniden adlandırma yok) | Yazma sürerken SIGINT (Ctrl+C) | Çıplak Parquet: 2.992.794 → **0 satır**, `_SUCCESS` yok, okunamıyor (`UNABLE_TO_INFER_SCHEMA`). Delta: 2.992.794 satır, sağlam | Toplu çıktılar Delta'da (H09 Tuzak Köşesi: "teslim tek bir kayıt") | **Denendi** · `kanit/kesme-deneyi.txt`, `kanit/t5-kesme-kontrol.txt` |
| K7 | **Checkpoint nesne deposunda** | Checkpoint'i S3'e koymak | Durum deposu her yığında dosya yeniden adlandırıyor; S3'te bu kopyala+sil. Akış 1 yığın süresi en çok 40,7 s (yerel diskte 15,9 s) → tetiği aştı | Yerel/kalıcı disk (8.6). Bedeli: kapsayıcı silinirse durum gider (denenmedi) | **Denendi** (ölçüm) · `kanit/akis-ckpt-s3.txt`, `kanit/akis-ckpt-yerel.txt` |
| K8 | **Küçük dosya birikmesi** (akış → Delta) | Uzun çalışma, 30 s'de bir küçük ekleme | `uyarilar` tablosu 429 nesneye çıktı, `_delta_log` büyüdü; 200 olay/s'de bile Akış 1 yığını ortanca 30,7 s (H04 Tuzak Köşesi: "milyonlarca küçük dosya") | Delta `OPTIMIZE` (birleştirme), daha seyrek yazma | **Gözlendi** · `kanit/kirilma-akis.txt` (4. çalıştırma) |
| K9 | **Index'siz servis sorgusu** | Mongo'da index yok, 806.400 belge | p99 2.916,2 ms > kart sınırı 200 ms (H08 Tuzak Köşesi: COLLSCAN) | Bileşik index `(sensor_id, pencere_bas ↓)` → p99 9,0 ms | **Ölçüldü** · `kanit/a5-servis.txt` |
| K10 | **Join stratejisinin yanlış seçilmesi** | Spark'ın boyut tahmini 13,7 MB > 10 MB eşik | Planda SortMergeJoin, 57,5 MB shuffle (H05 Tuzak Köşesi: "iki taraf da shuffle'dan geçiyor") | `broadcast()` ipucu → 7,7 MB (7.4) | **Ölçüldü** · `kanit/performans-karari.txt` |
| K11 | **Spark sürücü belleği (1 GB)** | 410 MB ham metni doğrudan tekilleştirmek | İlk deneme bellek yetersizliğiyle düştü | Satırın md5 özetiyle saymak (10.2); üretimde ayrı yürütücü belleği | **Gözlendi** · rapor 10.2 |
| K12 | **Tek S3 düğümü** | `docker compose stop s3` | Toplu iş yazamaz, akış işinin Delta yazımı durur; akış işi açılışta ortanca tablosunu okuyamaz | Delta sayesinde yarım tablo yok (K6); üretimde çoğaltmalı nesne deposu | Denenmedi |
| K13 | **Kafka saklama süresi** | Akış işi 7 günden (168 saat) uzun durursa | Okunmamış olaylar sessizce silinir; tüketici hata almaz (H10 Tuzak Köşesi, Demo 7) | Saklama ≥ en uzun kesinti; ham arşiv S3'te; tüketici gecikmesini izlemek | Denenmedi (kitin ayarı) |
| K14 | **Bölüm sayısını sonradan değiştirmek** | Konuya bölüm eklemek | `murmur2 mod N` değişir, sensörler başka bölüme gider; geçiş anında sensör başına sıra bozulur (H10 Tuzak Köşesi) | Bölüm sayısını baştan tepe hıza göre seçmek (4.4, 6.3) | Denenmedi |
| K15 | **Monoton parça anahtarı** (100× ölçekte Mongo sharding) | `pencere_bas` ile parçalamak | Bütün yazmalar son parçaya gider (H08 Tuzak Köşesi) | Hash'li `sensor_id` ya da bileşik anahtar (4.4) | Denenmedi (tasarım) |

"Hiçbir yerde kırılmaz" demiyoruz. En zayıf iki noktamız **K1** (tek makinede tepe yük) ve **K4/K12** (her şey tek
kopya). İkisi de bilinçli sadeleştirme, üretim karşılıkları 3.3'te.

## 11.2 Denenen kırılmaların ayrıntısı

Her deney için yönergenin üç sorusu: ne gördük, neye bakınca gördük, gerçek sistemde ne yapardık.

**K1 · tepe yük (Fatih, 2026-12-06).** Üretici `--hiz 400` (kartın 2 katı), watermark 10 dk, tetik 30 s.
*Gördük:* Akış 1'in yığın süresi tetiğe dayandı (Mongo durmadan önce: ortanca 18,5 s, en çok 29,8 s). Kesintilerden
sonra birikmiş veriyle tetiği açıkça aştı (ortanca 23,9 s, en çok 75,5 s). Akış 2 aynı yükte rahat (ortanca 4,3 s).
*Neye bakınca:* `StreamingQueryProgress.durationMs.triggerExecution` (`analiz/veri/akis/kirilma-*.json`). Durumlu
operatörlerin payı yığın başına yalnız 2,8–9,9 s, gerisi `foreachBatch` içinde.
*Gerçekte:* tetiği 60 s yapmak, uyarıları yalnız Mongo'ya hemen, Delta'ya toplu yazmak, `OPTIMIZE`. Ölçek büyürse
Spark kümesi (4.4).

**K2–K4 · üç kesinti, aynı çalıştırma (Fatih, 2026-12-06).** Sırasıyla `kill -9`, Mongo durdurma, Kafka durdurma.
*Gördük:* iş her seferinde aynı checkpoint'ten sürdü. Mongo durunca iş hatayla durdu (veri kaybetmek yerine). Kafka
60 s yokken üretici bekletip yeniden gönderdi.
*Neye bakınca:* checkpoint'teki `offsets/` ↔ `commits/` numaraları, akışın 5 dk sayımlarının Kafka'dan toplu
yeniden sayımla karşılaştırılması (600 sayım, 0 fark), Kafka'daki tekil mesaj ↔ üreticinin gönderdiği.
*Gerçekte:* 3.2'deki üretim sütunu: RF = 3, Mongo replika kümesi. Mongo kesintisinde akışın durması bilinçli bir
C seçimi. A tercih edilseydi Delta'ya yazmayı sürdürüp Mongo'yu sonradan Delta'dan doldururduk (9.2).

**K5 · geç veri patlaması (Ayberk, 2026-12-11).** Yönerge Adım 11.4 ve Z11 aynı deneyi istiyor: geç veri oranını
kartın değerinden (%5) %30'a çıkarıp watermark'ın kaç olayı kaçırdığını ölçmek. Aynı süre (20 dk), aynı hız
(200 olay/s), iki ayrı konu (`sensorler-gec05`, `sensorler-gec30`). İki konu da seçtiğimiz W = 8 dk ile, 8.3'teki
yöntemle baştan oynatıldı.

Deney 2026-12-11'de Ayberk'in bilgisayarında, kit sıfırdan kurulduktan sonra yapıldı. Akış hattının ortanca tablosu
için toplu veri README 4. bölümün 0. ve 4. adımlarıyla yeniden üretildi.

*Tablo 11.2 — Geç veri oranına göre watermark kaybı (20 dk, 200 olay/s, Akış 2; `kanit/kirilma-deneyi-gec-orani.txt`)*

| Geç oranı · W | Üreticinin gönderdiği | Kafka'daki mesaj | Bire bir tekrar | W'den geç gelen | Akışın okuduğu | Watermark'ın attığı | Kayıp ≤ %1 | Durum satırı (en çok) |
|---|---|---|---|---|---|---|---|---|
| %5 (kart) · 8 dk | 236.614 | 237.133 | 519 | %1,04 | 237.133 | 1.475 (**%0,62**) | ✓ | 193.215 |
| %30 · 8 dk | 236.477 | 236.960 | 483 | %6,26 | 236.960 | 9.009 (**%3,80**) | ✗ | 174.746 |
| %30 · 10 dk | 236.477 | 236.960 | 483 | %0,00 | 236.960 | 0 (**%0**) | ✓ | 220.967 |

*Gördük:* kartın oranında W = 8 dk'lık kararımız tutuyor (%0,62; 8.3'teki %0,65 ile aynı düzey). Geç oranı 6 kat
artınca aynı W ile kaybedilen olay da yaklaşık 6 kat arttı (%0,62 → %3,80) ve kartın sınırını 3,8 kat aştı. W = 10 dk
bütün geç olayları kurtardı, çünkü üreticinin en büyük gecikmesi 600 s. Bunun bedeli: susan sonucu 900 s'de çıkar
(8.3) ve durum %26 büyür (174.746 → 220.967 satır).
*Neye bakınca:* Spark'ın `numRowsDroppedByWatermark` sayacı (`kanit/akis-gec*-w*.txt`) ve Kafka'daki varış − olay
zamanı dağılımı. Ölçülen kayıp, varış gecikmesinden yapılan tahminden düşük çıkıyor (%6,26 → %3,80). Nedeni 8.3'teki
gibi: watermark bir önceki yığının en büyük olay zamanından hesaplanıyor, yani bir yığın geriden geliyor.
*Neden çıktı gönderilenden fazla?* Üretici olayların %0,2'sini iki kez gönderiyor ve "gönderilen" sayısına
katmıyor. Kafka'daki mesaj − gönderilen = bire bir tekrar sayısı, iki konuda da birebir tuttu (519 ve 483). Akış bunları
`dropDuplicatesWithinWatermark` ile ayıklıyor (8.5).
*Gerçekte:* kart "%5 geç" diyor. %30'luk bir patlama kartın dışında bir durum, ama bağlantı kopukluğunda gerçekçi.
Sabit bir W ile iki koşul birlikte tutmaz. Geç oranı panoda izlenir; eşiği aşınca uyarılar "geçici olarak güvenilmez"
işaretlenir; geç olaylar yan çıktıya yazılıp toplu hatta düzeltilir.

**K6 · toplu yazmanın yarıda kesilmesi (Sude, 2026-12-05).** Ayrıntı ve tablo 5.3'te. Kırılma açısından özeti:
nesne deposunda yarım kalan bir `overwrite` çıplak Parquet tablosunu **sessizce boşaltır**. Okuyan iş hata
vermez, boş sonuç görür (pano sıfır gösterir). Tablo biçimi bunu engelliyor.

**K7 · checkpoint yeri (Fatih).** Ayrıntı 8.6'da. Aynı yük S3 checkpoint'iyle tetiği aştı (Akış 1 en çok 40,7 s),
yerel diskte aşmadı (15,9 s).

## 11.3 Derslerden çıkan kırılma noktaları ve bizdeki karşılığı

*Tablo 11.3 — Tuzak Köşesi satırları ↔ sistemimiz*

| Ders | Tuzak Köşesi satırı (belirti) | Bizde |
|---|---|---|
| H04 | "Yazma çöktü, tablo yarım görünüyor" | K6, Delta ile çözüldü |
| H04 | "Klasörü listelemek dakikalar sürüyor" / küçük dosya | 5.2: 224 dosyada listeleme 4,8 kat yavaş; K8 |
| H05 | Shuffle büyük, iş yavaş · büyük ⋈ küçük join | K10 |
| H05 | Veri çarpıklığı | Verimizde yok: sensör başına en çok ÷ ortanca 1,027 (6.1) |
| H08 | Mongo sorgusu yavaş (index yok) · monoton anahtar | K9 · K15 |
| H09 | "Yazma yarıda kaldı, rapor boş" | K6 |
| H10 | "Tüketici bazı olayları iki kez işledi" | K2: idempotent yazma ile 0 fark |
| H10 | "Bölüm ekledik, sıra garantisi bozuldu" | K14 |
| H10 | "Yeni grubu başlattım, eski olayları hiç görmedi" (`latest`) | 8.5: canlı iş `latest`, yeniden oynatma `earliest` |
