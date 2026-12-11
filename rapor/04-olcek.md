# 4. Ölçek ve eşik kararı (Z1)

Hesap betiği: `analiz/z1_olcek.py` → `kanit/z1-olcek.txt`. Betik yalnız ölçülmüş sayıları çarpar; sonuçlar
`kanit/olcumler-ayberk.csv`'ye "hesap:" notuyla girer. Birimler: GB = 10⁹ bayt, TB = 10¹² bayt.

## 4.1 Girdiler: nereden geliyor?

*Tablo 4.1 — Hesabın girdileri*

| Girdi | Değer | Kaynak |
|---|---|---|
| Ortalama hız | 200 olay/s | Senaryo kartı (`kanit/senaryo.txt`) |
| Tepe yük | ortalamanın 2 katı → 400 olay/s | Senaryo kartı |
| Saklama | 365 gün (ham veri) | Senaryo kartı |
| Olay başına boyut (JSON) | **143,5 bayt** | Ölçüm: 430.629.126 bayt ÷ 3.000.000 olay (`is/t1_bicim.py`, 5.1) |
| Parquet zstd sıkıştırma | **12,48 kat** | Ölçüm: 430.629.126 ÷ 34.515.640 bayt (5.1) |
| Tek üreticinin hızı | **40.872 mesaj/s** (`acks=all` + idempotent) | Ölçüm (`is/a2_acks.py`, Tablo 6.4) |
| Kafka saklama | 168 saat (7 gün) | Kitin varsayılanı `log.retention.hours` (H10 sunumu, "Saklama süresi") |

## 4.2 Hacim: zarf arkası hesap

Formül (yönerge Adım 4): **olay/s × bayt × 86.400 × saklama günü = saklanan ham veri.**

200 olay/s × 143,5 bayt × 86.400 s = **17.280.000 olay/gün ≈ 2,48 GB/gün** (JSON) →
× 365 gün = **≈ 0,91 TB/yıl** ham JSON. Parquet zstd'de (÷ 12,48) **≈ 72,6 GB/yıl**.

*Tablo 4.2 — Ölçeğe göre hacim (hesap, `kanit/z1-olcek.txt`)*

| Ölçek | Ort. olay/s | Tepe olay/s | Tepe giriş | Olay/gün | JSON/gün | JSON/365 gün | Parquet/365 gün | Kafka'da 7 gün | Tepe ÷ tek üretici |
|---|---|---|---|---|---|---|---|---|---|
| **1× (kart)** | 200 | 400 | 57,4 KB/s | 17.280.000 | 2,48 GB | **0,91 TB** | **72,6 GB** | 17,4 GB | %1,0 |
| 10× | 2.000 | 4.000 | 574,2 KB/s | 172.800.000 | 24,80 GB | 9,05 TB | 725,7 GB | 173,6 GB | %9,8 |
| 100× | 20.000 | 40.000 | 5.741,7 KB/s | 1.728.000.000 | 248,04 GB | 90,54 TB | 7.256,6 GB | 1.736,3 GB | %97,9 |

Varsayımlar: olay boyutu ve sıkıştırma oranı ölçekle değişmez; 10× ve 100× "10 ve 100 kat sensör" demektir
(sensör başına hız aynı); Kafka sütunu tek kopyadır (RF = 3'te üç katı); tekrar ve kirli kayıtlar (%0,4) ihmal.

## 4.3 Ortalamaya mı tepeye mi göre?

**Karar: tepeye (400 olay/s) göre.** Gerekçe ölçümden: kitte akış işi tepe yükte geri düştü. 400 olay/s'de Akış 1'in
yığın süresi ortanca 23,9 s, en çok 75,5 s ile 30 s'lik tetiği aştı (`kanit/kirilma-akis.txt`, 8.8). Ortalamaya göre
kurulan bir sistem her gün en yoğun saatte geride kalır. Olaylar Kafka'da beklediği için kaybolmaz, ama uyarı
gecikir ve kartın 600 s'lik uyarı sınırı tam en yoğun saatte, yani en çok gerektiği anda aşılır.
Depolama ise ortalamaya göre planlanır, çünkü saklanan hacim günlük toplamdır ve tepe saat bunu değiştirmez.
*Alternatif: ortalamaya göre planlamak ve tepe saatte birikmeyi Kafka'ya bırakmak — veri kaybolmaz ama uyarı süresi
tepe saatte aşılır (ölçülen en uzun yığın 75,5 s ve birikerek büyüyor); bu yüzden seçmedik.*

## 4.4 Tek makine mi, dağıtık mı? (H1 eşik tablosu)

H1 ders notunun eşik tablosu (BSM461 Hafta 1 Ders Notu, §7 "Tek Makine 2026'da Nereye Kadar Gider?") veri
boyutuna göre doğru aracı verir. Tablo 4.2'deki hacimlerimizi bu tablonun bantlarına yerleştirdik:

*Tablo 4.3 — H1 eşik tablosu (H01 §7) ve hacimlerimizin düştüğü bant*

| Veri boyutu | Durum (H01 §7) | Doğru araç (H01 §7) | Bizde bu banda düşen (Tablo 4.2) |
|---|---|---|---|
| < 1 GB | Belleğe rahat sığar | pandas, Excel, R — dağıtık sisteme gerek yok | 1×: bir günün Parquet'i (≈ 186 MB, 5.2) |
| 1 – 10 GB | Dizüstünün belleğine sığar (dikkatli tiplerle) | pandas/Polars + Parquet · DuckDB | 1×: bir günün JSON'u (2,48 GB) |
| 10 – 100 GB | Dizüstüne sığmaz; sunucu sınıfı RAM ile sığar ya da hiç belleğe alınmaz | DuckDB, Polars — diskten akıtarak işler | 1×: bir yılın Parquet'i (72,6 GB) · 10×: bir günün JSON'u (24,80 GB) |
| 100 – 500 GB | Belleğe sığmaz, diske sığar | DuckDB, Polars — hâlâ tek makine | 100×: bir günün JSON'u (248,04 GB) |
| 500 GB – birkaç TB | Tek sunucuda mümkün, ama zorlanır | Güçlü tek sunucu veya küçük küme — ölçün, karar verin | 1×: bir yılın ham JSON'u (0,91 TB) · 10×: bir yılın Parquet'i (725,7 GB) |
| > birkaç TB, sürekli büyüyor | Tek makine gerçekten yetmiyor | Dağıtık sistem (Spark, dağıtık depolama) | 10×: bir yılın ham JSON'u (9,05 TB) · 100×: bir yılın Parquet'i (7.256,6 GB) ve ham JSON'u (90,54 TB) |

Tabloyu şöyle okuyoruz: 1×'te işlenen veri (günlük ve yıllık Parquet) tek makine bantlarında; yalnız saklanan ham
JSON "tek sunucuda mümkün, ölçün, karar verin" bandında. 10×'te ham veri dağıtık banda geçiyor, yıllık Parquet ise
"ölçün, karar verin" bandında kalıyor. 100×'te bütün yıllık hacimler dağıtık bandında. Aşağıdaki üç karar bu
bantlardan çıkıyor. H06 sunumunun Tuzak Köşesi (Demo 5) slaytındaki kural da aynı yönde: *"veri tek makineye
sığıyorsa tek makine aracı (pandas, DuckDB) neredeyse her zaman daha hızlı ve basit."*

**1× (kart): veri tek makineye sığar.** Bir yılın ham JSON'u ≈ 0,91 TB tek bir sunucunun diskine sığar; Parquet'te
72,6 GB'tır. Bir günün Parquet'i yaklaşık 186 MB (5.2'deki hesap) ve belleğe sığar. Giriş hızı 57,4 KB/s'dir. Tek
bir üretici, tek kopyalı Kafka'ya bunun 102 katını gönderdi (40.872 ÷ 400). Ölçülen hiçbir sınır depolama ya da
Kafka'da değil.

**İlk tıkanan bileşen: akış işinin yazma tarafı.** Kafka ve depolamada büyük pay varken, kitte ilk kırılan akış
işi oldu: 400 olay/s'de yığın süresi tetiği aştı. Darboğaz durumlu operatörler değildi (yığın başına 2,8–9,9 s);
süre `foreachBatch` içindeki Delta ekleme ve Mongo upsert'te geçiyordu (8.8). Yani tek makine **hacim** olarak
yeter, ama tek Spark sürecinin 1 GB sürücüyle **yazma işi** tepe yüke yetmiyor. Bunun için dağıtık sisteme geçmek
gerekmez: tetiği 60 s yapmak ve uyarıları Delta'ya seyrek yazmak önerimiz (11. bölüm K1).
Tek makine kararının asıl bedeli hacim değil **erişilebilirlik**: her bileşen tek kopya (3.3). Bu yüzden üretimde
hacim gerektirmese de Kafka ve Mongo'yu 3 düğümle öneriyoruz (6.4).

**10×: depolama ve akış dağıtığa geçer.** Yıllık ham JSON 9,05 TB'a çıkar. Tek diske sığmaz, nesne deposuna
(çok düğümlü S3) gider. Parquet 726 GB, toplu iş için hâlâ tek makinede işlenebilir. Akış 4.000 olay/s'ye çıkar:
kitte 400 olay/s'de geri düşen akış işi küme ister. Spark yürütücüleri çoğalır, Kafka bölüm sayısı tüketici
paralelliğine göre artırılır (ör. 3 → 12; H10: bölüm sayısını baştan, beklenen en yüksek hıza göre seç). Tepe yük,
kitte ölçülen tek üreticinin hızının yalnız %9,8'i.

**100×: her katman dağıtık.** Yıllık 90,5 TB ham JSON ve 7,3 TB Parquet ancak dağıtık nesne deposunda durur. Kafka'da 7
günlük veri 1,74 TB, RF = 3 ile 5,2 TB eder ve çok broker'lı küme gerekir. Tepe yük (40.000 olay/s) kitte ölçülen tek
üreticinin hızının %97,9'u. Toplamada birden çok üretici ya da toplayıcı gerekir. Servis deposunda 20.000 sensörün
geçmişi birikir, MongoDB parçalanır (sharding). Parça anahtarı monoton `pencere_bas` olmamalı, çünkü bütün yazmalar
son parçaya gider (H08 Tuzak Köşesi). `sensor_id` hash'i ya da `(sensor_id, pencere_bas)` bileşik anahtarı kullanılır.
Ham JSON'un 365 gün saklanması bu ölçekte ana maliyettir. Ham katmanı da sıkıştırarak saklamak gerekir (5.1:
JSON → Parquet 12,5 kat küçülüyor).

*Tablo 4.4 — Ölçeğe göre mimari değişikliği (özet)*

| Bileşen | 1× | 10× | 100× |
|---|---|---|---|
| Kafka | 1 broker yeter (üretimde 3, erişilebilirlik için) · 3 bölüm | 3 broker · bölüm ≥ yürütücü çekirdeği | çok broker · çok üretici · 5,2 TB (RF 3) |
| Ham depolama | tek disk 0,91 TB/yıl | nesne deposu 9 TB/yıl | dağıtık nesne deposu 90 TB/yıl · ham da sıkıştırılmış |
| Toplu işleme | tek makine Spark (ya da DuckDB) | tek makine sınırda, küme önerilir | Spark kümesi |
| Akış işleme | tek süreç, tetik 60 s ile tepe yüke yetiştirilir | Spark kümesi | Spark kümesi, çok bölüm |
| Servis deposu | tek Mongo (üretimde replika kümesi) | replika kümesi | parçalanmış küme, hash'li anahtar |
