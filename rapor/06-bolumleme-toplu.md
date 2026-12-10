# 6. Bölümleme, çoğaltma, tutarlılık (Z3)

> 6.1–6.2 toplu verideki ölçümler (Sude); 6.3–6.5 Kafka konusu, çoğaltma, CAP/PACELC ve akıştaki idempotentlik (Fatih).

Ölçüm: `is/t3_sicak.py`, temizlenmemiş 3.000.000 satır, 8 bölüm (kitte `spark.sql.shuffle.partitions = 8`).
Sayılar `kanit/t3-sicak.txt` ve `kanit/olcumler-sude.csv` dosyalarından.

## 6.1 Aday anahtarlar ve sıcak nokta

Her aday için iki sayı ölçtük: en büyük tek değerin toplamdaki payı ve `hash(anahtar) mod 8` ile 8 bölüme dağıtınca en
dolu bölümün ortalamaya oranı (1,00 = kusursuz denge; H03 ders notu §3).

*Tablo 6.1 — Aday bölüm anahtarları (8 bölüm)*

| Anahtar | Farklı değer | En büyük değer | Payı | En dolu ÷ ortalama |
|---|---|---|---|---|
| `sensor_id` | 201 (200 sensör + boş) | sensor-079 | %0,52 | 1,32 |
| `bolge` | 8 (7 bölge + boş) | Akdeniz | %14,50 | 2,14 |
| `tarih` | 14 | 2026-12-04 | %7,14 | 2,00 |
| `saat` (Türkiye saati) | 24 | 01 | %4,18 | 1,46 |

**Verimizde sıcak anahtar yok.** En çok ölçüm gönderen sensörün payı %0,52 (200 sensörde eşit pay %0,50 olurdu).
Sensör başına satır sayısı en çok 15.620, ortanca 15.202: en çok ÷ ortanca = **1,027**. En az 9.630 satır gönderen
sensör ise fazla değil eksik gönderiyor (veri kaybı, 7. bölüm Toplu 2). `bolge` ve `tarih`'te de en büyük değerin payı
eşit paya çok yakın (%14,50 ↔ 1/7 = %14,3; %7,14 ↔ 1/14 = %7,14).

**O hâlde 2,14 ve 2,00 nereden geliyor?** Dengesizlik sıcak bir değerden değil, **az sayıda farklı değerin 8 bölüme
hash çakışmasıyla dağılmasından** geliyor: 8 bölge değeri 8 bölüme düşerken bazı bölümlere iki değer, bazılarına
hiç değer düşmüyor. Bu iki durumun çözümü farklıdır, ikisini de ölçtük:

*Tablo 6.2 — En dengesiz aday (`bolge`, 2,14) için iki çözüm*

| Çözüm | Farklı değer | En dolu ÷ ortalama |
|---|---|---|
| Önce: `bolge` | 8 | 2,14 |
| Tuzlama: en büyük değer (Akdeniz) → Akdeniz#0…#7 | — | **2,57** (kötüleşti) |
| Bileşik anahtar: (`bolge`, `tarih`) | 112 | **1,30** |
| Bileşik anahtar: (`bolge`, `sensor_id`) | 407 | 1,36 |

Tuzlama sıcak değeri parçalara bölmek için vardır (H05 §6). Burada sıcak değer olmadığı için tek bir değeri 8'e bölmek
çakışmaları azaltmadı, artırdı (2,14 → 2,57). Farklı değer sayısını artıran bileşik anahtar dengeyi 1,30'a indirdi.

**Toplu taraftaki kararımız.**
- Dosya düzeni `tarih` (5.2): okuma tarafında gün budaması için. Burada denge sorunu yok, çünkü `repartition("tarih")`
  her günü tek dosyaya yazıyor ve günler eşit büyüklükte (Spark UI'da ana aşamanın 14 görevi 0,8–0,9 s sürdü, 7.3).
- Toplulaştırma anahtarı `sensor_id` (Toplu 2): 1,32 ile sensör düzeyindeki en dengeli aday.
- `bolge` gibi az değerli bir anahtara göre veri dağıtmak gerekseydi tek başına değil `(bolge, tarih)` olarak dağıtırdık.
*Alternatif: tuzlama — verimizde sıcak değer olmadığını ölçtüğümüz ve tuzlama dengeyi 2,14'ten 2,57'ye kötüleştirdiği
için seçmedik.*

## 6.2 Tekrar eden olaylar ve idempotentlik

Üretici bazı olayları bilerek iki kez yazıyor. Bütün alanları aynı olan satırları saydık: **6.036 fazladan kopya
(%0,201)**. Bu sayı üreticinin kendi bildirdiği tekrar sayısıyla birebir aynı (`kanit/uretim-toplu.txt`: "içinde 6.036
tekrar"). Yani olay kimliği olmasa da bütün alanlara göre karşılaştırma tekrarları eksiksiz buluyor.

**Sonucu bozuyor mu?** Evet. Tekilleştirmeden sayınca **200 sensörün hepsinin** ölçüm sayısı değişiyor, en büyük fark
46 satır. Toplu 2'nin kayıp oranı ölçüm sayısına dayandığı için tekrarlar kaybı olduğundan az gösterirdi. Bu yüzden temiz
tabloyu üretirken bütün alanlara göre tekilleştiriyoruz (`dropDuplicates`, `is/ortak_toplu.py` → `temizle()`; hem `t4_kirli.py` hem `toplu_is.py` bunu çağırır). Betik `overwrite` ile
yazıyor: aynı ham veriyle ikinci kez çalışırsa aynı temiz tabloyu üretir, sonucu ikinci kez değiştirmez (idempotent;
H03 ders notu §2).
*Alternatif: tekrarları tutup sonuçta "yaklaşık" saymak — 200 sensörün hepsinin sayısını değiştirdiği için seçmedik.
Alternatif: yalnızca `(sensor_id, olay_zamani)` çiftine göre tekilleştirmek — aynı milisaniyede aynı sensörden iki farklı
ölçüm gelirse birini yanlışlıkla atardı. Bütün alanlar karşılaştırıldığında bu risk yok ve sayı üreticininkiyle tuttu.*

## 6.3 Kafka konusu: bölüm anahtarı ve bölüm sayısı

Ölçüm: `is/a1_kafka.py` (Kafka'daki mesajlar baştan okunup bölüm başına sayıldı) ve `is/a2_acks.py`. Sayılar
`kanit/a1-kafka.txt`, `kanit/a2-acks.txt` ve `kanit/olcumler-fatih.csv` dosyalarından.

**Anahtar `sensor_id`.** Aynı sensörün bütün mesajları aynı bölüme düşer, bu yüzden sensör başına sıra korunur. Pencere
ve tekilleştirme bu sıraya güvenir. Ölçümde hiçbir sensör birden çok bölüme düşmedi (443.589 mesaj). `sensor_id`'si
olmayan kirli kayıtlar boş anahtarla gelir ve rastgele bir bölüme gider (98 mesaj, 3 bölüme dağılmış); akış bunları zaten
almıyor. 6.1'deki ölçüme göre `sensor_id`'de sıcak anahtar yok (en çok ÷ ortanca 1,027).

*Tablo 6.3 — Bölüm sayısına göre denge (aynı üretici, 200 olay/s)*

| Bölüm | Mesaj | Bölüm başına sensör | En dolu ÷ ortalama |
|---|---|---|---|
| 3 (kit varsayılanı) | 443.589 | 70 · 58 · 73 | **1,090** |
| 6 | 59.133 | 25–41 | 1,215 |

Dengesizlik sıcak bir anahtardan değil, 200 anahtarın hash ile bölümlere dağılmasından geliyor; bölüm başına anahtar
azaldıkça artıyor (6.1'deki `bolge` sonucunun aynısı).

**Bölüm sayısı: 3.** Yük gerekçesi yok: kartın tepe yükü 400 olay/s × 143,5 bayt ≈ 57 KB/s (hesap; olay boyutu
`kanit/olcumler-sude.csv`). Tek bir bölüm ve tek bir üretici bile bunun çok üstünde: `acks=all` + idempotent üretici
saniyede **40.872** mesaj gönderdi (Tablo 6.4). Bölüm sayısı burada Spark'ın tüketici paralelliğini belirliyor; kitte
tek makine olduğu için 3 yeterli ve dengesi 6'dan iyi.
*Alternatif: 6 bölüm — tek makinede paralellik kazancı yok ve ölçülen dengesizlik daha yüksek (1,215 ↔ 1,090). Gerçek
ölçekte (kartın üst sınıflarında saniyede on binlerce olay) bölüm sayısı tüketici sayısına göre artırılır; o zaman
anahtar başına sıra yine korunur.*

## 6.4 Çoğaltma, CAP ve PACELC

*Tablo 6.4 — Üretici onayı (200.000 mesaj, 3 tekrar, tek kopyalı konu)*

| Ayar | Mesaj/s (ort.) | Teslim hatası | Yazılan ÷ gönderilen |
|---|---|---|---|
| `acks=0` | 59.486 | 0 | 1,0000 |
| `acks=1` | 44.460 | 0 | 1,0000 |
| `acks=all` | 36.550 | 0 | 1,0000 |
| `acks=all` + idempotent (üreticinin varsayılanı) | 40.872 | 0 | 1,0000 |

Bu ölçüm, akış işinin yeniden oynatmaları çalışırken alındı. Turlar arası fark büyük (ör. `acks=1`: 38.341–52.491), bu
yüzden `acks=1` ile `all` arasındaki sıralamaya güvenmiyoruz. Kitte tek kopya olduğu için iki ayar aynı şeyi bekler.
Ölçülen sonuç şu: en güvenli ayar bile tepe yükün yüz katından hızlı.

**Kitte:** Kafka tek düğüm, tek kopya (KIT_README §8). Düğüm ölürse onaylanmış mesaj da gider. Kırılma deneyinde Kafka
60 s durduruldu: üretici bekletip yeniden gönderdi, kayıp olmadı (`kanit/kirilma-akis.txt`). Ama bu yalnız disk
sağlam kaldığı için böyle; disk kaybında veri gider.

**Üretimde önerimiz:** çoğaltma 3, `min.insync.replicas = 2`, üretici `acks=all` + idempotent.
- Bir düğüm kaybında yazma sürer (2 kopya hâlâ eş).
- İki düğüm kaybında yazma durur (üretici hata alır), okuma sürer. **Bölünmede tutarlılığı (C) erişilebilirliğe (A)
  tercih ediyoruz:** onaylanmış bir ölçüm kaybolursa kayıp oranı yanlış çıkar.
- **PACELC:** Kafka bu ayarla PC/EC. Bölünme yokken de `acks=all` her yazmada eş kopyaları bekler, yani gecikmeyi
  tutarlılık için öder. Bu bedel Tablo 6.4'te tek kopyada bile görünür (`acks=0` ↔ `all`).
- **MongoDB (servis deposu, 9. bölüm)** kitte tek düğüm. Üretimde 3 üyeli replika kümesi, `w: majority`. Okuma, servisin
  "son durum" sorusu için birincil üyeden yapılır: PC/EC. Pano saniyeler mertebesinde eski veriyi tolere eder; ikincil
  üyeden okumak (EL) bir seçenek, ama p99 zaten 9 ms olduğu için gerek yok.
- **S3/Delta:** 6.1–6.2 ve 5.3. Delta'nın atomik teslimi, okuyucunun yarım yığın görmesini engeller.
*Alternatif: `acks=1` — lider kopyayı yazınca onaylar, lider ölürse eşlere geçmemiş mesaj kaybolur. Kartın kayıp
sınırının (%1) %0,65'i watermark'a gidiyor (8.3); Kafka'da ek kayba bırakılacak pay küçük, bu yüzden seçmedik.*

## 6.5 Akışta idempotentlik

İki ayrı tekrar kaynağı var ve ikisi de ele alınıyor:
1. **Üreticinin yeniden denemesi.** Ağ hatasında aynı mesajı ikinci kez yazabilir. Idempotent üretici (üretici kimliği +
   bölüm başına sıra numarası) bunu Kafka'da engeller; üreticinin varsayılanı bu. Kafka'nın 60 s'lik kesintisinden
   sonra konudaki tekil mesaj sayısı üreticinin gönderdiğiyle aynı çıktı (496.710), yani kayıp olmadı. Yeniden
   denemeden doğan tekrarı ayrıca ölçmedik: konudaki bire bir tekrarlar (1.051) uygulama düzeyi tekrarlardan
   ayırt edilemiyor.
2. **Uygulama düzeyi tekrar.** Üretici olayların %0,2'sini bilerek iki kez gönderiyor (Kafka için iki ayrı mesaj).
   Bunları akış `dropDuplicatesWithinWatermark` ile temizliyor; etkisi 8.5'te ölçüldü (sayımların %45,9'u değişirdi).

Akışın çıktısında idempotentlik, Delta'ya yığın numarasıyla ekleme ve Mongo'ya anahtarlı upsert ile sağlanıyor (8.5).
Toplu tarafta temiz tablo `overwrite` ile aynı sonucu üretiyor (6.2).
