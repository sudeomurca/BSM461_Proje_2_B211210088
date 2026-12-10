# 8. Akış hattı (Z8)

İş: `is/akis_iot.py` (Spark 3.5 Structured Streaming). Girdi: Kafka konusu `sensorler` (anahtar `sensor_id`).
Çıktı: Delta tabloları `s3a://tablolar/iot/akis/<ad>/uyarilar` ve `…/sensor_durum`, ayrıca MongoDB'de
`bsm461.uyarilar`, `sensor_durum` ve `sensor_durum_gecmis` (9. bölüm). Ölçüm betikleri `is/a1_kafka.py` … `is/a4_dogruluk.py`.
Bütün sayılar `kanit/olcumler-fatih.csv` ve adı geçen `kanit/` dosyalarından gelir. Ölçüm verisi: üretici
`--hiz 200` (senaryo kartının ortalaması) ile 30 dakika çalıştı ve Kafka'ya tekrarlar dahil 355.311 mesaj yazdı
(`kanit/a1-kafka.txt`).

## 8.1 Sorular ve kartın dayattıkları

- **Akış 1 (eşik):** Son 10 dakikada anomali gösteren sensör hangisi? 10 dk pencere, 1 dk kayarak ilerler, anahtar `sensor_id`.
- **Akış 2 (susan / kayıplı):** 5 dakikalık pencerede hiç mesaj göndermeyen (susan) ya da beklenenden az mesaj gönderen
  (kayıplı) sensörler hangileri? 5 dk sabit pencere.
- Tanımlar `PROJE.md` → "Ortak tanımlar". Anomali tanımı toplu hatla aynı. Akış, bölge×saat ortanca tablosunu açılışta
  toplu hattın temiz tablosundan aynı ifadeyle hesaplar (168 satır) ve olaylarla broadcast join yapar.

Senaryo kartının üç koşulu birbiriyle çatışıyor (`kanit/senaryo.txt`):

| Koşul | Değer | Akışa etkisi |
|---|---|---|
| Uyarı süresi | ≤ 600 s | Sonuç, pencere kapanmadan çıkabilmeli |
| Geç veri | olayların %5'i, en fazla 10 dk geç | Watermark 10 dk'ya yaklaştıkça daha az geç olay atılır |
| Kayıp sınırı | ≤ %1 olay sayıma girmeyebilir | Watermark'ın bir alt sınırı var (8.3) |

## 8.2 Hat

**Kafka → JSON çözme → temizleme → tekilleştirme → anomali işareti → iki pencereli toplulaştırma → foreachBatch (Delta + Mongo).**

- **Temizleme:** toplu hatla aynı karar (10. bölüm): `sensor_id` ya da `olay_zamani` yoksa satır alınmaz, eksik bölge
  `sensorler.csv`'den doldurulur.
- **Tekilleştirme:** `dropDuplicatesWithinWatermark(bütün alanlar)`. Durum, watermark süresi kadar tutulur (8.5).
- **Saat dilimi:** oturum UTC'de. `saat_tr`, ortanca join'i için Türkiye saatine çevrilir; toplu hatla aynı.

## 8.3 Watermark (en önemli karar)

**Geç veri ölçüldü** (`kanit/a1-kafka.txt`): Kafka'ya varış zamanı ile `olay_zamani` arasındaki fark, mesajların
%5,05'inde 30 s'den fazla, en fazla 600 s. Gecikmesi W'den büyük olanların payı: 2 dk → %4,23 · 5 dk → %2,63 ·
8 dk → %1,04 · 9 dk → %0,52 · 10 dk → %0.

**Watermark deneyi** (`kanit/a3-watermark.txt`). Aynı 30 dakikalık veri, beş W değeriyle Kafka'dan baştan yeniden
oynatıldı. Her yığına 6.000 ofset verildi, bu da 200 olay/s'de ≈ 30 s'lik veri ve gerçek akıştaki bir tetiğe
karşılık geliyor; böylece watermark gerçek zamandaki gibi ilerliyor. "Atılan" sütunu, Spark'ın
`numRowsDroppedByWatermark` sayacından alındı.

*Tablo 8.1 — Watermark ↔ kayıp ↔ susan sensör sonucunun gecikmesi (355.311 girdi satırı)*

| W | Atılan geç olay | Durum satırı (en çok) | Susan sonucu çıkış süresi (hesap: 5 dk + W) | Kayıp ≤ %1 | ≤ 600 s |
|---|---|---|---|---|---|
| 2 dk | 13.183 (%3,71) | 52.094 | 420 s | ✗ | ✓ |
| 5 dk | 7.692 (%2,16) | 121.370 | 600 s | ✗ | ✓ |
| **8 dk** | **2.268 (%0,64)** | 191.417 | 780 s | ✓ | ✗ |
| 9 dk | 484 (%0,14) | 214.988 | 840 s | ✓ | ✗ |
| 10 dk | 0 (%0) | 237.850 | 900 s | ✓ | ✗ |

Ölçülen kayıp, varış gecikmesinden yapılan tahminden biraz düşük çıktı (8 dk: %0,64 ↔ %1,04). Bunun nedeni,
watermark'ın bir önceki yığının en büyük olay zamanından hesaplanması ve dolayısıyla bir yığın kadar geriden gelmesi.

**Karar: W = 8 dk.** Akış 2'de iki koşul birlikte sağlanamıyor: 600 s'ye sığan en büyük W (5 dk) olayların
%2,16'sını atıyor. Kayıp sınırını koruyan en küçük W ise 8 dk (%0,64). **Kayıp sınırını koruyup susan sensör
sonucunda uyarı süresinden ödün verdik (780 s).** Gerekçe: geç gelen olayları atmak, bir sensörü haksız yere "susan"
ya da "kayıplı" gösterir. Yanlış alarm, 3 dakika geç gelen doğru alarmdan daha pahalı. Akış 1 bu ödünden etkilenmez
(8.4). W büyüdükçe durum da büyür (8 dk'da 191 bin satır); bu bellekte rahatça tutulabiliyor.
*Alternatif: W = 5 dk — 600 s'yi tutturur ama ölçülen kayıp %2,16, yani kartın sınırının iki katı; bu yüzden seçmedik.
Alternatif: W = 10 dk — hiç kayıp yok ama sonuç 900 s'de çıkar ve durum %24 daha büyük; %1 sınırı için gereksiz.*

## 8.4 Çıktı modu: Akış 1 update, Akış 2 append

- **Akış 1 update modunda.** Her tetikte (30 s), anomali sayısı değişen (sensör, pencere) satırları yazılır. Bu yüzden
  uyarı, pencere kapanmadan çıkar ve gecikmesi W'ye bağlı değildir. Append modunda aynı sonuç ancak pencere sonu + W
  sonra çıkardı: 10 dk + 8 dk = 1.080 s, yani 600 s'yi aşardı.
- **Akış 2 append modunda.** "0 mesaj" kararı ancak pencere kesinleşince verilebilir. Update modu her tetikte yarım
  sayımlar yazar ve henüz dolmamış her pencere "kayıplı" görünürdü.
- **0 mesajlı sensör satır üretmez.** Bu yüzden `foreachBatch` içinde kesinleşen her pencere, 200 satırlık sensör
  listesiyle çapraz birleştirilir ve eksikler 0 ile doldurulur.

## 8.5 Tekrarlar ve teslim garantisi

**Tekrarlar sayımı bozuyor.** Kafka'da 719 mesaj bire bir tekrar (`kanit/a1-kafka.txt`). Watermark'ın hiç olay
atmadığı oynatmada (W = 10 dk) tekilleştirme kapatılsaydı, 600 (sensör, pencere) sayımından **281'i (%46,8)** değişirdi
ve 373 fazladan olay sayılırdı (`kanit/a4-dogruluk.txt`). Kayıp oranı sayıma dayandığı için bu kabul edilemez.

**Tam bir kez ölçüldü.** Aynı oynatmanın 5 dk sayımları, Kafka'daki aynı verinin toplu (batch) okunup aynı temizleme
ve tekilleştirmeyle yeniden sayılmasıyla karşılaştırıldı: akış **173.013** olay, toplu **173.013** olay, 600 sayımda
**0 fark**.

Garantinin üç parçası:
1. **Kaynak tekrar oynatılabilir.** Kafka ofsetleri checkpoint'te. İş çökünce, son teslim edilmemiş yığın aynı
   ofsetlerle yeniden işlenir.
2. **Delta'ya idempotent ekleme.** `foreachBatch` içinde `txnAppId = <ad>-<sorgu>` ve `txnVersion = yığın numarası`
   kullanılıyor. Delta bu çifti işlem günlüğüne yazar; aynı yığın yeniden gelirse eklemeyi atlar.
3. **Mongo'ya upsert.** Anahtar `(sensor_id, pencere_bas)`: yeniden oynatılan yığın aynı belgenin üzerine yazar, etkisi bir kez olur.

Kırılma deneyinde bu garanti üç kesintiden sonra da tuttu: `kill -9`, MongoDB'nin durdurulması ve Kafka'nın 60 s
durdurulması. Sonrasında akışın sayımı Kafka'dan toplu yeniden sayımla yine birebir aynıydı (314.509 ↔ 314.509 olay,
0 fark; `kanit/kirilma-akis.txt`, `kanit/a4-dogruluk-sensorler-kirilma.txt`).
*Alternatif: tekrarları tutup yaklaşık saymak — sayımların %46,8'ini değiştirdiği için seçmedik. Alternatif: Delta'ya
MERGE — aynı garantiyi verir, ama her yığında hedef tabloyu okuyup birleştirir. Yalnız ekleme yapan bir çıktı için
yığın numarasıyla idempotent ekleme daha dar ve ucuz bir yol.*

**Başlangıç ofseti.** `startingOffsets = latest`: canlı izleme yalnız yeni olaylarla başlar, geçmişi toplu hat
işler. Checkpoint varsa bu ayar dikkate alınmaz ve iş kaldığı ofsetten devam eder (kırılma deneyinde gösterildi).
Deneylerdeki yeniden oynatmalarda `earliest` kullanıldı.

## 8.6 Checkpoint yeri: S3 ↔ yerel disk

Aynı canlı akış (200 olay/s, tetik 30 s) checkpoint önce S3'te, sonra kapsayıcının yerel diskinde olacak şekilde
çalıştırıldı (`kanit/akis-ckpt-s3.txt`, `kanit/akis-ckpt-yerel.txt`).

*Tablo 8.2 — Yığın süresi (ortanca · en çok)*

| Checkpoint | Akış 1 | Akış 2 |
|---|---|---|
| S3 | 21,3 s · 40,7 s | 11,6 s · 39,1 s |
| Yerel disk | 13,1 s · 15,9 s | 3,8 s · 7,6 s |

Durum deposu her yığında durum dosyalarını checkpoint'e yazıp yeniden adlandırır. Nesne deposunda yeniden adlandırma,
kopyalayıp silmek demektir (H04 §6; 5.2'deki tartışmanın aynısı). S3'te Akış 1'in en uzun yığını 40,7 s ile 30 s'lik
tetiği aştı. **Karar: yerel disk.** Bedeli: kapsayıcı silinirse checkpoint de gider. O durumda iş baştan başlar, Delta'nın
idempotent eklemesi çift yazmayı engeller, ama durum (pencereler ve tekilleştirme) kaybolur.
*Alternatif: S3'te checkpoint — kalıcı, ama ölçülen yığın süresi tetiği aştığı için seçmedik. Üretimde bunun yerine
kalıcı bir yerel disk ya da HDFS kullanılırdı.*

## 8.7 Doğruluk: susan ve kayıplı sınıflaması

Üreticinin kuralı biliniyor (`araclar/grup.py`, grup B211210088): 19'un katı olan 10 sensör, saatin kendine ait
5 dakikasında susar; 31'in katı olan 6 sensör olaylarının %36'sını kaybeder. W = 8 dk oynatmasının kesinleşmiş
pencerelerinde akışın kararı bu kuralla karşılaştırıldı (`kanit/a4-dogruluk.txt`): susan **2/2**, kayıplı **18/18**,
normal **580/580**; yanlış sınıflama yok. Kayıplı bulunan 6 sensör, toplu hattın Tablo 7.4'teki 1. grubunun aynısı
(031, 062, 093, 124, 155, 186). Susan bulunan 2 sensör de 2. gruptan.

**Sınır:** 30 dakikalık veride yalnız 3 pencere kesinleşti, yani susan vakası yalnız 2. Kırılma konusundaki ayrı
çalıştırma da aynı sonucu verdi (2/2, 18/18; `kanit/a4-dogruluk-sensorler-kirilma.txt`).

## 8.8 Akış hattının sınırları (Z11'e girdi)

`kanit/kirilma-akis.txt`:
- **Tepe yük (400 olay/s, kartın 2 katı):** Akış 1'in yığın süresi ortanca 23,9 s, en çok 75,5 s; tetiği (30 s) aştı
  ve iş geri düşmeye başladı. Akış 2 aynı yükte ortanca 4,2 s. Darboğaz durumlu işlem değil: 200 olay/s'lik 4. çalıştırmada durumlu operatörlerin
  güncelleme + teslim süresi yığın başına 2,8–9,9 s, yığın süresi ise 28–46 s (`analiz/veri/akis/kirilma-akis1_esik.json`). Süre `foreachBatch` içindeki Delta'ya ekleme ve Mongo'ya upsert'te geçiyor. Uzun çalışmada `uyarilar` tablosu 429 küçük nesneye çıktı.
  Öneri: Akış 1'in tetiğini 60 s yapmak (uyarı süresi yine ≪ 600 s), uyarıları Delta'ya daha seyrek yazmak,
  Delta `OPTIMIZE`.
- **MongoDB durursa** iş hatayla durur: servis deposuna yazamayan yığın teslim edilmez. Mongo açılınca iş kaldığı
  yerden devam eder ve veri kaybolmaz.
- **Kafka 60 s durursa** üretici bekletip yeniden gönderir, akış işi bekler. Konudaki tekil mesaj sayısı üreticinin
  gönderdiğiyle aynı (496.710), yani kayıp 0.
