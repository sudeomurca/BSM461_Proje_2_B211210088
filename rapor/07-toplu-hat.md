# 7. Toplu hat (Z5)

İş: `is/toplu_is.py`. Girdi: ham JSON (`s3://ham/iot/`) ve boyut tablosu `s3://ham/boyut/iot/sensorler.csv`
(200 satır). İş önce temizleme adımını çalıştırıp temiz Parquet tablosunu yazar (`s3://islenmis/iot/temiz/`,
2.992.794 satır; kararlar 10. bölümde, sayımları `is/t4_kirli.py`), sonra soruları bu tablodan cevaplar. Çıktı: üç Delta tablosu (`s3://tablolar/iot/toplu1_bolge_saat`,
`toplu2_sensor`, `toplu2_model`) ve grafik için küçük CSV'ler (`analiz/veri/`). Bütün sayılar `kanit/toplu-is.txt`,
`kanit/anomali-dagilim.txt`, `kanit/performans-karari.txt` ve `kanit/olcumler-sude.csv` dosyalarından.

Hat: **ham JSON → temizleme (tekilleştirme, karantina, bölge düzeltme) → boyut tablosuyla join → toplulaştırma →
Delta'ya yazma.**

## 7.1 Sorular ve anomali tanımı

- **Toplu 1:** Bölgeye ve günün saatine (Türkiye saati) göre sıcaklık deseni nasıl?
- **Toplu 2:** Model bazında anomali sıklığı ve sensör başına veri kaybı oranı nedir? (`sensorler.csv` ile join)

**Anomali tanımı veriden çıkarıldı** (`kanit/anomali-dagilim.txt`). Titreşim iki ayrı kümeye ayrılıyor:
2.979.490 ölçüm 0–0,5 aralığında (p50 = 0,200, p99 = 0,326), 12.112 ölçüm 1,5–4,0 aralığında. **0,5–1,5 aralığında
hiç ölçüm yok.** Eşiği bu boşluğun ortasına, **titresim > 1,0** olarak koyduk. Sıcaklık için ölçümün kendi bölge × saat
ortancasından sapmasına baktık. Titreşimi normal olan ölçümlerde en büyük sapma **5,17 °C**. Eşik
**sapma > 10 °C** bu değerin yaklaşık iki katı. İki koşul neredeyse aynı satırları buluyor (12.112 ve 12.111 satırın
12.106'sı ortak). Tanım: *anomali = titresim > 1,0 YA DA sıcaklık > bölge×saat ortancası + 10 °C* (toplam 12.117 ölçüm).
Eşikler `--titresim-esik` ve `--sicaklik-sapma` parametreleridir. Akış hattı aynı tanımı kullanır.
*Alternatif: yüzdelik eşik (ör. p99,9 = 3,364) — tanım gereği satırların yalnız %0,1'ini (≈ 2.993) işaretler, oysa
anomali kümesi 12.112 ölçüm ve 1,5'ten başlıyor. Anomalilerin yaklaşık dörtte üçünü kaçırırdı (hesap). Ölçülen
boşluk daha sağlam bir sınır verdiği için seçmedik.*

**Veri kaybı oranı:** `1 − sensörün ölçüm sayısı ÷ bütün sensörlerin ortanca ölçüm sayısı` (en az 0). Ortanca
**15.170** ölçüm/sensör. Sensör seçimi eşit dağılımlı olsaydı rastgele sapmanın büyüklüğü ≈ √15.170 ÷ 15.170 = %0,8
olurdu (hesap). Bu yüzden "kayıplı" sınırını bunun 6 katından fazla, %5 koyduk.

## 7.2 Map / shuffle / reduce yapısı ve `explain()` yorumu

Plan dosyaları: `kanit/explain-1.txt` (Toplu 2) ve `kanit/explain-2.txt` (Toplu 1), `explain(mode="formatted")`.
Plan aşağıdan yukarı okunur (H06 ders notu §5).

**Toplu 2 (`kanit/explain-1.txt`).**

```
Sort (22) ← Exchange (21) rangepartitioning(anomali_orani DESC, 8)
 └ BroadcastHashJoin Inner (19)  ← BroadcastExchange (18) ← Scan csv sensorler.csv (16)
    └ HashAggregate (15) ← Exchange (14) hashpartitioning(sensor_id, 8) ← HashAggregate (13) partial_count/sum
       └ BroadcastHashJoin LeftOuter (11) ← BroadcastExchange (10) ← ObjectHashAggregate (9)
          │                                   ← Exchange (8) hashpartitioning(bolge, saat_tr, 8)
          │                                   ← ObjectHashAggregate (7) partial_percentile ← Scan parquet (4)
          └ Scan parquet (1)
```

- **Map tarafı:** iki Parquet taraması (1) ve (4), filtreler, iki broadcast join ve kısmi toplulaştırmalar (7) ve (13).
  Bunlar her görevin kendi dosya parçasında, veri taşımadan yaptığı işlerdir.
- **Exchange (8)** `groupBy(bolge, saat_tr)` yüzünden var: aynı bölge×saatin ölçümleri farklı görevlerde. Doğru ortanca
  için hepsinin aynı görevde toplanması gerekir. Öncesindeki kısmi toplulaştırma (7) sayesinde ağdan satırlar değil, her
  görevin 168 grubu için ara özetler geçiyor. Spark UI'da bu aşama 2.992.794 satır okuyup yalnız 2.352 kayıt
  (14 görev × 168 grup), 7,7 MiB yazıyor (`kanit/spark-ui-asama-gorev-dagilimi.png`). Bu, MapReduce'taki combiner'ın
  karşılığıdır (H05 §4).
- **Exchange (14)** `groupBy(sensor_id)` yüzünden var: sensör başına sayım için bir sensörün bütün ölçümleri tek
  görevde olmalı. Kısmi sayım (13) her görevden en fazla 200 satır gönderir. Toplulaştırma anahtara göre yeniden
  dağıtım gerektirdiği için bu shuffle kaçınılmazdır (H05 §3).
- **Exchange (21)** `orderBy(anomali_orani)` yüzünden var: bütün sonucu sıralamak için değerler aralıklara bölünüyor.
  200 satırlık bir sonuç için ucuz.
- **BroadcastExchange (10) ve (18)** shuffle değil: 168 satırlık ortanca tablosu ve 200 satırlık `sensorler.csv` her
  göreve bir kez kopyalanıyor (map tarafı join, H05 §5.2). Join stratejisi iki join'de de **BroadcastHashJoin**. (11)
  bizim `broadcast()` ipucumuzla, (19) Spark'ın kendi seçimiyle (tablo 10 MB eşiğinin altında).
- **Aşağı itilen filtreler:** tarama (4) `PushedFilters: [IsNotNull(titresim), LessThanOrEqual(titresim,1.0), …]`,
  yani normal ölçüm koşulu Parquet okuyucusunda uygulanıyor. Tarama (1) `IsNotNull(sensor_id)`: Spark bu koşulu
  `sensorler.csv` ile yapılan iç join'den kendisi türetti (sensörsüz satır eşleşemez). Sütun budaması: (1) 7 veri
  sütunundan 5'ini okuyor, `olay_zamani` ve `nem` hiç okunmuyor (`ReadSchema`).

**Toplu 1 (`kanit/explain-2.txt`).** Daha kısa bir plan: Scan parquet (1) → Filter (2) → kısmi HashAggregate (4) →
**Exchange (5)** `hashpartitioning(bolge, saat_tr, 8)` (`groupBy`) → HashAggregate (6) → **Exchange (7)**
`rangepartitioning(bolge, saat_tr)` (`orderBy`) → Sort (8). Join yok. Aşağı itilen filtre
`[IsNotNull(titresim), LessThanOrEqual(titresim,1.0), IsNotNull(sicaklik)]`, okunan sütunlar `bolge, sicaklik, nem,
titresim, saat_tr`.

## 7.3 Spark UI

Ekran görüntüleri iş çalışırken `http://localhost:4040` adresinden alındı (`--bekle`):
`kanit/spark-ui-isler.png` (işler), `kanit/spark-ui-asamalar.png` (aşamalar ve shuffle boyutları),
`kanit/spark-ui-asama-gorev-dagilimi.png` (en uzun aşamalardan birinin görev süresi dağılımı).

Görev süresi dağılımı: ana tarama aşamasının **14 görevi** en az 0,8 s, ortanca 0,8 s, en çok 0,9 s sürüyor ve her biri
≈ 670 KiB / ≈ 213.700 satır okuyor. Görev sayısı gün sayısına eşit, çünkü temiz tablo her günü tek dosyada tutuyor
(5.2, düzen c). Günler eşit büyüklükte olduğu için görevler de eşit. Çarpıklık yok, bu da 6.1'deki ölçümle tutarlı.

## 7.4 Performans kararı: ortanca tablosunu açıkça broadcast etmek

**Gözlem.** Spark, `sensorler.csv`'yi kendisi broadcast etti ama olaylar ⋈ bölge×saat ortancası join'ini sort-merge
join olarak bıraktı. Spark join stratejisini, iş çalışmadan önceki boyut tahminine göre seçer (H05 §5.2). Bu tahmini
ölçtük (`toplu_is.py --tahmin`, `kanit/broadcast-tahmini.txt`): 168 satırlık ortanca tablosu için tahmin
**14.335.205 bayt (13,7 MB)**, otomatik broadcast eşiği 10.485.760 bayt (10 MB). Tahmin, toplulaştırmanın satırları
168'e indireceğini bilemediği için girdiye (30,1 MB) yakın kalıyor ve eşiği aşıyor. Kitte uyarlamalı sorgu yürütme
(AQE) açık (Spark 3.5 varsayılanı; planın kökü `AdaptiveSparkPlan`, `kanit/explain-1.txt`) ve AQE bir join'i çalışma
anında broadcast'e çevirebilir. Tablo 7.1'deki join türleri bu yüzden iş bittikten sonraki **son** plandan okundu
(`toplu_is.py` → `son_plan()`): AQE de bu join'i çevirmedi. Sonuç: 3 milyon satırlık olay
tablosu join anahtarına göre shuffle ediliyor.

**Karar.** `isaretle()` içinde ortanca tablosunu `F.broadcast(…)` ile işaretledik.

**Ölçüm.** Aynı sorgu (Toplu 2'nin sensör tablosu) üç biçimde kuruldu. Önce ölçüme girmeyen bir ısınma turu çalıştı,
sonra 7 tur boyunca denemeler dönüşümlü (A B C A B C …) çalıştırıldı. Bir anlık yavaşlama hep aynı denemeye binmesin
diye böyle yaptık. Shuffle baytı Spark REST API'sinden, turun bütün aşamalarının shuffle write toplamı olarak alındı
(`kanit/performans-karari.txt`).

*Tablo 7.1 — Join stratejisinin etkisi (7 tur)*

| Deneme | Son plandaki join'ler | Exchange (hash) | Shuffle / tur | Görev / tur | Süre ort. | Süre ortanca |
|---|---|---|---|---|---|---|
| A · otomatik broadcast kapalı | SortMerge Inner, SortMerge LeftOuter | 4 | 57,5 MB | 39 | 1,90 s | 1,91 s |
| B · Spark'ın kendi seçimi (önce) | **Broadcast** Inner, SortMerge LeftOuter | 3 | 57,5 MB | 39 | 1,86 s | 1,83 s |
| C · `broadcast(ortanca)` (sonra) | **Broadcast** Inner, **Broadcast** LeftOuter | 2 | **7,7 MB** | 37 | **1,72 s** | **1,65 s** |

**Sonuç (B → C):** makineler arası taşınan veri **%86,6 azaldı** (60.305.314 → 8.095.937 bayt/tur), bir Exchange
kalktı, süre ortalamada **0,14 s (%7,6)**, ortancada **0,18 s (%10,0)** kısaldı. C'nin 7 turundan 6'sı 1,62–1,77 s
arasında, biri 2,03 s.

**Tekrarlanabilirlik.** README'deki adımlar baştan sırayla yeniden çalıştırıldıktan sonra aynı ölçüm bir kez daha
alındı (`kanit/performans-karari-tekrar.txt`). Shuffle yine 57,5 MB → 7,7 MB, süre B'de 1,78 s, C'de 1,58 s
(ortalama; ortancada 1,76 → 1,56 s). Join türleri ve Exchange sayıları iki çalıştırmada aynı. Aynı ikinci
çalıştırmada iki toplu sorunun bütün sonuç tabloları (`analiz/veri/*.csv`) ilkiyle bayt bayt aynı çıktı.

**Yorum.** Süre kazancı bayt kazancından çok küçük, çünkü kitte Spark tek makinede çalışıyor ve shuffle ağdan değil
yerel diskten geçiyor (kitin bilinçli sadeleştirmesi). Gerçek bir kümede bu 50 MB her turda ağdan geçerdi. Üstelik
olay tablosu büyüdükçe büyür, ortanca tablosu ise bölge × saat olduğu için veri ne kadar büyürse büyüsün 168 satırda
kalır. Broadcast'in bilinen bedeli (küçük tablo büyüdükçe her makineye kopyalamanın pahalanması, H05 §5.2) bu
tabloda ortaya çıkmaz.
*Alternatif: hiçbir şey yapmamak (B) — 7,4 kat fazla shuffle ürettiği için seçmedik. Alternatif:
`spark.sql.autoBroadcastJoinThreshold` eşiğini yükseltmek — Spark'ın tahmini girdi boyutuna dayandığı için eşiğin
ne kadar yükseltileceği belirsiz olurdu ve büyük tabloların da yanlışlıkla broadcast edilmesi riskini getirirdi. Yalnız
bu join'i hedefleyen ipucu daha dar bir değişiklik olduğu için onu seçtik.*

## 7.5 Sonuçlar

**Toplu 1** (`toplu1_bolge_saat`, 7 bölge × 24 saat; Şekil 1, `kanit/grafik-toplu1-bolge-saat.png`).

*Tablo 7.2 — Bölge başına günlük sıcaklık döngüsü (anomali olmayan ölçümler, Türkiye saati)*

| Bölge | En düşük | Saat | En yüksek | Saat | Genlik |
|---|---|---|---|---|---|
| Güneydoğu | 28,57 °C | 03 | 36,57 °C | 15 | 8,00 °C |
| Akdeniz | 26,11 °C | 03 | 34,12 °C | 15 | 8,01 °C |
| Ege | 20,99 °C | 03 | 28,98 °C | 15 | 7,99 °C |
| Marmara | 17,70 °C | 03 | 25,70 °C | 15 | 8,00 °C |
| İç Anadolu | 13,72 °C | 03 | 21,73 °C | 15 | 8,01 °C |
| Karadeniz | 12,11 °C | 03 | 20,11 °C | 15 | 8,00 °C |
| Doğu Anadolu | 7,29 °C | 03 | 15,28 °C | 15 | 7,99 °C |

> **Şekil 1 bulgusu:** Yedi bölgenin hepsinde sıcaklık 03.00'te en düşük, 15.00'te en yüksek. Günlük genlik her
> bölgede 8,0 °C (7,99–8,01). Bölgeler yalnızca sabit bir düzeyle ayrışıyor: 03.00'te Güneydoğu 28,57 °C,
> Doğu Anadolu 7,29 °C.

Zaman dilimi notu: `olay_zamani` UTC'dir. Saat Türkiye saatine çevrilmeden (UTC) gruplansaydı en sıcak saat 12.00
görünürdü (hesap: 15 − 3). Bu yüzden `saat_tr` sütununu temizleme adımında bir kez hesaplıyoruz.

**Toplu 2 — model** (`toplu2_model`; Şekil 2, `kanit/grafik-toplu2-model.png`).

*Tablo 7.3 — Model bazında anomali ve kayıp*

| Model | Sensör | Ölçüm | Anomali | Binde | Anomalisi > %1 sensör | Ort. kayıp | Kaybı > %5 sensör |
|---|---|---|---|---|---|---|---|
| TX-200 | 25 | 373.190 | 4.081 | **10,94** | **10** | %1,92 | 2 |
| TX-100 | 41 | 622.393 | 1.943 | 3,12 | 0 | %0,31 | 0 |
| SN-10 | 39 | 576.391 | 1.785 | 3,10 | 0 | %2,94 | 6 |
| KM-5 | 55 | 818.915 | 2.515 | 3,07 | 0 | %2,13 | 6 |
| SN-12 | 40 | 601.905 | 1.793 | 2,98 | 0 | %1,26 | 2 |

Anomali oranı en yüksek 10 sensörün hepsi TX-200 ve numaraları ardışık: **sensor-181 … sensor-190**, oranları
%2,14–2,49. Onlardan sonraki en yüksek oran %0,41 (sensor-003, SN-10). Bu 10 sensör çıkarılınca kalan 15 TX-200
sensörünün sıklığı binde **3,06** (hesap, Tablo 7.3 ve `kanit/toplu-is.txt`'teki sensör listesinden:
(4.081 − 3.383) ÷ (373.190 − 145.368)), yani öteki modellerle aynı.

> **Şekil 2 bulgusu:** TX-200'ün anomali sıklığı (binde 10,94) öteki dört modelin (binde 2,98–3,12) 3,5–3,7 katı. Ama fark
> modelin tamamından değil, 25 sensöründen 10'undan (sensor-181 … 190) geliyor: kalan 15 TX-200 sensörü binde 3,06.

**Toplu 2 — veri kaybı** (`toplu2_sensor`; Şekil 3, `kanit/grafik-toplu2-kayip.png`).
200 sensörün **16'sının** kaybı %5'ten fazla. Bu 16 sensör iki ayrı gruba ayrılıyor. Kaybın türünü görmek için her
sensörün ölçümlerini saatin 12 adet 5 dakikalık dilimine dağıttık (`analiz/veri/toplu2_kayip_turu.csv`).

*Tablo 7.4 — Kaybı %5'ten fazla 16 sensör*

| Grup | Sensörler | Kayıp | Dolu dilim (12'de) | Tür |
|---|---|---|---|---|
| 1 (6 sensör) | sensor-031, 062, 093, 124, 155, 186 | %35,4–36,7 | 12 / 12 (dilimler arası en az ÷ en çok 0,81–0,92) | zamana yayılmış kayıp |
| 2 (10 sensör) | sensor-019, 038, 057, 076, 095, 114, 133, 152, 171, 190 | %7,1–9,2 | **11 / 12**: her sensörde bir dilim 14 gün boyunca boş | periyodik susma |

Grup 1'in numaraları 31'in, grup 2'ninkiler 19'un katları. Grup 2'deki her sensör saatin belirli bir 5 dakikasında hiç
ölçüm göndermiyor (dilim sensöre göre değişiyor, ör. sensor-133: 55–59. dk, sensor-095: 5–9. dk). 1/12 = %8,3 de
ölçülen %7,1–9,2 kayıpla tutarlı. Kayıp modele değil sensöre bağlı: grup 1 ve 2'nin sensörleri dört farklı modelde
(SN-10, KM-5, SN-12, TX-200).

> **Şekil 3 bulgusu:** 200 sensörün 184'ünde kayıp %5'in altında. 6 sensör ölçümlerinin %35,4–36,7'sini zamana
> yayılmış biçimde, 10 sensör ise %7,1–9,2'sini her saat aynı 5 dakikada tamamen susarak kaybediyor.

Bu ayrım akış hattının "susan sensör" sorusu için doğrudan girdidir: grup 2 her saat 5 dakika susar, bu yüzden 5
dakikalık pencerede "hiç mesaj yok" koşulu grup 2'yi yakalar. Grup 1 ise susmadan mesaj kaybeder ve ancak
beklenenden az mesajla görünür.
