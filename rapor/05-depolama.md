# 5. Depolama: biçim, nesne deposu, tablo biçimi (Z2, Z4, Z7)

Ölçüm ortamı: başlangıç kiti (Spark 3.5.3 `local[*]`, sürücü belleği 1 GB, SeaweedFS S3), Windows 11 + Docker
Desktop (WSL 2), 20 çekirdek. Veri: `uretici.py --grup B211210088 --sablon iot --toplu 3000000 --gun 14`
(14 gün, 3.000.000 satır; içinde 6.036 tekrar, `kanit/uretim-toplu.txt`). Süreler ısınma turundan sonra 5 kez
ölçülmüş ortalamadır; tek tek değerler `kanit/olcumler-sude.csv` dosyasında. Bütün sayılar bu dosyadan ve
`kanit/t1-bicim.txt`, `kanit/t2-duzen.txt`, `kanit/t5-delta.txt`, `kanit/kesme-deneyi.txt` dosyalarından gelir.

## 5.1 Dosya biçimi: JSON → Parquet (Z2)

**Ne yaptık.** Üretici her günü tek bir JSON satırları dosyasına (`s3://ham/iot/tarih=…/parca-….jsonl`) yazıyor.
Ham katmanı olduğu gibi bıraktık (kaynağın kendi biçimi, yeniden işlenebilir). İşlenmiş katmanı Parquet'e çevirdik
ve şemayı elle verdik (`is/ortak_toplu.py` → `SEMA`). Ölçüm betiği: `is/t1_bicim.py`.

*Tablo 5.1 — Aynı 3.000.000 satırın biçime göre boyutu ve aynı sorgunun süresi (sorgu: bölgeye göre ortalama sıcaklık)*

| Biçim | Dosya | Boyut | JSON ÷ biçim | Yazma (1 kez) | Sorgu (5 kez ort.) |
|---|---|---|---|---|---|
| JSON (ham) | 14 | 410,7 MB | 1,0 | — | 0,96 s |
| Parquet snappy | 21 | 44,2 MB | 9,3 | 4,3 s | 0,31 s |
| Parquet zstd | 21 | 32,9 MB | 12,5 | 5,0 s | 0,26 s |
| Parquet gzip | 21 | 32,3 MB | 12,7 | 4,4 s | 0,26 s |

- Olay başına ortalama boyut JSON'da **143,5 bayt** (410,7 MB ÷ 3.000.000 satır). Bu sayı Z1 ölçek hesabının girdisidir.
- Aynı sorgu Parquet zstd'de JSON'a göre **3,7 kat** (0,96 s ÷ 0,26 s), snappy'de 3,1 kat hızlı.
- Şema çıkarımı **4,84 s**, elle verilen şema **0,12 s** sürdü: çıkarım için Spark bütün JSON'u bir kez fazladan okuyor.

**Neden hızlandı.** Tablo 5.1'deki sorguda filtre yok, yalnız `bolge` ve `sicaklik` sütunları gerekiyor. Parquet'te
her sütun ayrı ve sıkıştırılmış saklandığı için okuyucu yalnız bu iki sütunu çözer (*projection pushdown*); dosyanın
tamamı da JSON'dan 12,5 kat küçüktür. JSON'da ise her satır baştan sona okunup çözülmek zorundadır (BSM461 H02 ders
notu, §7). Filtreli sorgularda Parquet'in ikinci kazancı da devreye girer: toplu işin Toplu 1 planında
(`kanit/explain-2.txt`) yalnız 5 sütun okunuyor (`ReadSchema: struct<bolge, sicaklik, nem, titresim, saat_tr>`) ve
`titresim <= 1.0` koşulu okuyucuya itiliyor (`PushedFilters: [IsNotNull(titresim), LessThanOrEqual(titresim,1.0),
IsNotNull(sicaklik)]`: *predicate pushdown*). Satır grubu istatistikleri koşulu sağlamayan blokları atlatır (H02 §8).

**Kodek kararı: zstd.** zstd, snappy'den **%25,5 küçük** (34.515.640 ↔ 46.304.665 bayt). Sorgu süresi bu veri boyutunda
snappy'den farklı değil (0,26 s ↔ 0,31 s, beş ölçümün aralıkları 0,24–0,30 s ve 0,30–0,33 s). Saklama süremiz
365 gün (senaryo kartı). Bu yüzden boyut, okuma süresinden daha önemli: aynı okuma süresiyle %25,5 daha az depolama.
Parquet'te her sayfa ayrı sıkıştırıldığı için kodek dosyanın bölünebilirliğini bozmaz (H02 §9).
*Alternatif: gzip — boyutu zstd'den yalnız %1,9 küçük (33,9 ↔ 34,5 milyon bayt) ve sorgu süresi aynı (0,26 s). Bu
veride iki kodek arasındaki fark ölçüm hassasiyetinin altında kaldı. Ders notundaki ölçümde (H02 §9) zstd gzip'ten hem
küçük hem hızlı çıkmıştı. Bizim ölçümümüz gzip'i öne çıkaracak bir fark göstermediği için zstd'de kaldık.
Alternatif: snappy (Spark varsayılanı) — aynı okuma süresi için %25,5 daha büyük olduğu için seçmedik.*

## 5.2 Nesne deposu ve dosya düzeni (Z4)

**Ne yaptık.** Kova düzeni: `ham/` (üreticinin JSON'u, dokunulmaz) → `islenmis/iot/temiz/` (temiz Parquet) ve
`islenmis/iot/karantina/` → `tablolar/iot/…` (Delta tabloları). Temiz tabloyu `tarih=YYYY-MM-DD/` klasörlerine böldük
ve yazmadan önce `repartition("tarih")` ile her günü tek dosyada topladık. Ölçüm betiği: `is/t2_duzen.py`. Dört düzeni
aynı veriyle yazıp tek bir günün sorgusunu (2026-11-28, sensör başına ölçüm sayısı) çalıştırdık.

*Tablo 5.2 — Dört dosya düzeni (zstd Parquet, 3.000.000 satır)*

| Düzen | Dosya | Ort. dosya | Yazma (1 kez) | Listeleme (5 kez ort.) | Tek gün: okunan dosya · bayt | Tek gün sorgusu (5 kez ort.) |
|---|---|---|---|---|---|---|
| (a) bölümsüz | 21 | 1,6 MB | 5,0 s | 0,016 s | 21 · 32,9 MB | 0,35 s |
| (b) `tarih=…/` | 28 | 1,2 MB | 8,2 s | 0,026 s | 2 · 2,4 MB | 0,25 s |
| (c) `tarih=…/` + `repartition(tarih)` | **14** | **2,3 MB** | 2,9 s | 0,020 s | **1 · 2,3 MB** | **0,20 s** |
| (d) `tarih=…/bolge=…/` | 224 | 0,1 MB | 12,2 s | 0,094 s | 16 · 2,2 MB | 0,37 s |

- **Bölümleme (a → c):** Tek gün sorgusu 21 dosya yerine 1 dosya, 32,9 MB yerine 2,3 MB okuyor (**14,3 kat az bayt**).
  Planda `PartitionFilters: [isnotnull(tarih), (tarih = 2026-11-28)]` görünüyor: öteki 13 günün klasörü hiç açılmıyor.
- **Küçük dosya (b, d):** `repartition` olmadan her Spark görevi her güne ayrı dosya açtı (b: 28 dosya). İkinci düzey
  (`bolge=`) eklenince dosya sayısı 224'e çıktı ve ortalama dosya 0,1 MB'a düştü. Bunun bedeli ölçüldü: listeleme 0,020 s'den
  0,094 s'ye (**4,8 kat**), yazma 2,9 s'den 12,2 s'ye çıktı ve tek gün sorgusu daha az bayt okumasına rağmen yavaşladı
  (0,37 s ↔ 0,20 s). Nesne deposunda her dosya ayrı bir HTTP isteği, listeleme sayfa sayfa yapılan bir istek dizisidir
  (H04 §5, §6 ve §7'deki demo).
- **Ölçüm notu:** (b) düzeninin ilk sorgusu 0,38 s, diğer dördü 0,20–0,23 s sürdü. Ortalamayı bu tek ölçüm yükseltiyor.
  Süre farkları 0,1–0,2 s düzeyinde; düzen kararını asıl taşıyan, okunan dosya ve bayt sayısıdır. Yazma süreleri
  birer kez ölçüldü ve öncesinde ısınma turu yok: ilk yazılan (a) JVM'in ilk çalışma maliyetini de taşıyor olabilir,
  bu yüzden (a) ile (c) arasındaki yazma farkını bir kazanç olarak saymıyoruz. (d)'nin 12,2 s'si ise ilk yazma değil.

**Neden `tarih`?** Toplu sorularımız gün ve saat üzerine (Toplu 1: günün saati; Toplu 2: 14 gün). Akış hattı da yeni
günleri ekler. Gün başına 2,3 MB, Parquet için küçük ama kabul edilebilir bir dosya. Gerçek hızda (senaryo kartı:
200 ölçüm/s) gün başına 17.280.000 olay düşer. Bu, bizim günlük ortalamamızın (2.992.794 ÷ 14 = 213.771 satır)
80,8 katıdır; günlük dosya aynı sıkıştırmayla ≈ 186 MB olur (hesap, ölçüm değil: 2,3 MB × 80,8). Bu boyut Parquet
için uygundur, yani gerçek ölçekte de `tarih` bölümlemesi küçük dosya üretmez.
*Alternatif: `tarih` + `bolge` iki düzeyli bölüm — dosya sayısını 16 kat artırdığı (14 → 224) ve listeleme ile yazmayı
yavaşlattığı için seçmedik. Bölge filtresi zaten satır grubu istatistikleriyle atlanabiliyor. Alternatif: bölümsüz — tek
gün sorgusunda 14,3 kat fazla bayt okuduğu için seçmedik.*

**HDFS yerine nesne deposunun bedeli.** Nesne deposunda klasör yoktur, "klasör" bir önektir. Bir klasörü yeniden
adlandırmak, içindeki her nesneyi tek tek kopyalayıp silmek demektir; atomik değildir (H04 §6). Spark'ın klasik teslim
yöntemi dosyaları `_temporary/`'den asıl klasöre taşır. S3'te bu taşıma yarıda kalırsa okuyan iş yarım bir klasör
görür. Bunu 5.3'teki kesme deneyinde çıplak Parquet ile gösterdik: yarıda kalan bir yazmadan sonra klasör boş kaldı ve
okunamaz hâle geldi. Bu, tablo biçimine geçmemizin (Z7) asıl gerekçesidir.

## 5.3 Tablo biçimi: Delta Lake (Z7)

**Ne yaptık.** Temiz olayları Delta tablosu olarak yazdık (`s3://tablolar/iot/olaylar`, `tarih` bölümlü, zstd). Toplu
işin üç sonuç tablosu da Delta'dır (7. bölüm). Ölçüm betiği: `is/t5_delta.py`.

**İki sürüm ve zaman yolculuğu.** Sürüm 0: son gün hariç 13 gün (2.779.029 satır, 13 dosya, `overwrite`, 10,0 s).
Sürüm 1: son günün eklenmesi (2026-12-04, 213.765 satır, 1 dosya, `append`, 0,8 s). `DESCRIBE HISTORY` iki sürümü
gösteriyor. Şimdiki sürüm 2.992.794 satır. `versionAsOf 0` ile okunan eski sürüm 2.779.029 satır ve içinde son günden
**0 satır** var (`kanit/t5-delta.txt`).

**Yarıda kesme deneyi.** Aynı temiz veriyi (2.992.794 satır, `surum = 1` sütunuyla) hem bir Delta tablosuna hem çıplak
bir Parquet klasörüne yazdık. Sonra ikisinin üzerine `surum = 2` sütunlu yeni bir `overwrite` başlattık ve yazma
sürerken Ctrl+C'nin gönderdiği sinyalle (SIGINT) kestik (`kanit/kesme-deneyi.txt`).

*Tablo 5.3 — Yarıda kesilen üzerine yazma*

| Hedef | Tam yazma süresi | Kesme anı | Kesmeden önce | Kesmeden sonra | Sonuç |
|---|---|---|---|---|---|
| Delta | 9,0 s | 4,3 s | 2.992.794 satır, surum {1} | 2.992.794 satır, surum {1} | sağlam; geçmişte yalnız sürüm 0 |
| Çıplak Parquet | 4,0 s | 2,3 s | 2.992.794 satır, surum {1} | 0 veri dosyası, `_SUCCESS` yok | okunamıyor (`UNABLE_TO_INFER_SCHEMA`) |

**Neden böyle oldu?** Çıplak Parquet'te `overwrite` işin başında eski dosyaları siler, sonra yenilerini yazar. Kesme bu
iki adımın arasına düştü: eski veri gitti, yenisi tamamlanmadı. Delta'da tablo, işlem günlüğündeki (`_delta_log`)
son sürümün listelediği dosyalardır. Yeni dosyalar yazılsa bile, son adımda günlüğe tek bir yeni kayıt eklenmeden
hiçbir okuyucu onları görmez. O kayıt yazılmadığı için tablo sürüm 0'da kaldı (H04 §6, tablo biçimlerinin teslimi
"tek küçük kayıt" hâline getirmesi).

**Tablo biçimi olmasaydı.** Akış hattı (02) her yığını bu tabloya eklerken ya da toplu iş geceleyin yeniden yazarken
çökme olursa, okuyan herkes Tablo 5.3'teki Parquet satırını yaşardı: boş ya da yarım bir tablo. Hata sessiz olurdu,
pano sıfır gösterirdi. Ayrıca yanlış bir düzeltme yazıldığında geri dönüş yolu olmazdı. Delta'da `versionAsOf` ile
önceki sürüm okunabiliyor.
*Alternatif: Apache Iceberg — aynı atomik teslim ve zaman yolculuğu garantilerini verir. Kitte Delta Lake hazır
geldiği ve ihtiyacımız olan iki özelliği (atomik yazma, zaman yolculuğu) yukarıdaki ölçümle karşıladığı için ikinci bir
tablo biçimi kurmadık. Bu bir ölçüm farkı değil, kurulum maliyeti kararıdır.*
