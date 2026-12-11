
# BSM461 Dönem Projesi — ortak bağlam (herkes okur, herkesin Claude'u okur)

> Bu dosya repo kökünde `PROJE.md` olarak durur. Claude'una iş verirken önce bunu, sonra kendi md'ni ver:
> "PROJE.md ve 0X-isim.md'yi oku, sıradaki adımdan devam et." Açıklama yapmana gerek kalmaz.

## Sabitler

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş — Dr. Öğr. Üyesi Sümeyye Kaynak |
| Grup kodu | `B211210088` (değişmez; her komutta `--grup B211210088`) |
| Şube | 2 |
| Repo | https://github.com/sudeomurca/BSM461_Proje_2_B211210088 (açık/public kalmalı) |
| Kit | https://github.com/sumeyyekaynak/bsm461-proje-kit — içeriği repo KÖKÜNE kopyalanır |
| Şablon | **iot** (Şablon 3 — IoT sensör telemetrisi ve anomali) — *öneri, grup onaylarsa sabitlenir* |
| Kafka konusu | `sensorler` · anahtar `sensor_id` |
| Alanlar | olay_zamani, sensor_id, bolge, sicaklik, nem, titresim |
| Boyut tablosu | `s3://ham/boyut/iot/sensorler.csv` (sensor_id, bolge, model, kurulum_yili) |
| **Teslim** | **11 Aralık 2026 Cuma 23.59** — rapor PDF + sunum PDF SABIS'e (tek kişi yükler), kod + kanit/ GitHub'a, `teslim` etiketi |
| Sunum | 13. **ya da** 14. hafta — sıra teslimden sonra kurayla belli olur; provayı 13. haftaya göre yapın. 10 dk + 2 dk soru, ilk slayt doldurulmuş omurga şeması |

## Senaryo kartımız (iot, B211210088)

Kit `grup.py`'den hesaplandı; `kanit/senaryo.txt` resmi çıktıyla kaydedilecek (`senaryo.py`).

| Koşul | Değer | Neyi belirler |
|---|---|---|
| Ortalama hız | 200 ölçüm/s | Z1 ölçek, Kafka bölüm sayısı |
| Tepe yük | ortalamanın 2 katı | Z1, kırılma deneyi hızı (`--hiz 400`) |
| Uyarı süresi | en geç 600 s | akış penceresi + çıktı modu |
| Geç veri | %5'i en fazla 10 dk geç | watermark |
| Kayıp sınırı | en fazla %1 sayım dışı | watermark ödünleşimi |
| Saklama | 365 gün | Z1 depolama hesabı |
| Servis p99 | en fazla 200 ms | Z6 servis deposu |

Neden iot: Elasticsearch zorunlu değil (pano Python grafiğiyle olur → 5 GB RAM yeter), kişisel veri yok (KVKK
notu kısa), kart gevşek ve tutarlı (600 s uyarı ↔ 10 dk geç veri — watermark gerekçesi doğal çıkıyor).
Log şablonunda kart "5 s'de uyarı, 10 dk geç veri" diyor: çok daha sert bir çatışma ve ES zorunlu.

## Sorularımız (taslak — Gün 0'da grup kesinleştirir)

| Tür | Soru | Neyi ortaya çıkarmalı |
|---|---|---|
| Akış 1 (eşik) | Son 10 dakikada sıcaklık ya da titreşimi eşiğin üstüne çıkan sensör hangisi? | anomali patlamaları |
| Akış 2 (sıralama/eğilim) | 5 dakikalık pencerelerde mesaj sayısı beklenenin çok altına düşen (susan/kaybeden) sensörler hangileri? | susan ve mesaj kaybeden sensörler |
| Toplu 1 | Bölge ve günün saatine göre sıcaklık deseni nasıl? | günlük döngü, bölge farkları |
| Toplu 2 | Model bazında anomali sıklığı ve sensör başına veri kaybı oranı nedir? (sensorler.csv join) | arızalı model / sensör grubu |

Kural: desenler **bizim verimizde sorguyla** gösterilir. Kodda gördüğümüzü değil, ölçtüğümüzü yazarız.

## Ortak tanımlar (Gün 0'da Fatih yazar, sonra değişmez)

- **Anomali:** `titresim > 1,0` YA DA `sicaklik > bölge×saat (Türkiye saati) ortancası + 10 °C`. Ortanca, titreşimi
  normal (≤ 1,0) ölçümlerden. Dayanak `kanit/anomali-dagilim.txt`: titreşim 0–0,5 ve 1,5–4,0 olarak ikiye ayrılıyor.
  Sude'nin toplu işi, Fatih'in akış işi ve Ayberk'in Toplu 2 grafiği **aynı** tanımı kullanır. Akış, ortanca
  tablosunu açılışta toplu işin temiz tablosundan (`s3a://islenmis/iot/temiz/`) aynı ifadeyle bir kez hesaplar.
- **Susan sensör:** 5 dk sabit pencerede **0 mesaj**. **Kayıplı sensör:** 0'dan fazla ama o penceredeki sensör başına
  ortanca mesaj sayısının **%80'inden az**. %80 sınırı `--hiz 200` (sensör başına 5 dk'da ≈ 300 mesaj) için: normal
  sensörün rastgele sapması ≈ %6 (hesap: √300 ÷ 300), kaybeden sensörlerin seviyesi ≈ %64.
- **Toplu veri üretim tarihi:** üretici toplu veriyi *bugünden geriye* N gün olarak yazar; başka gün üretilen veri
  aynı dağılımda ama farklı tarihli olur ve anomali saatleri kayar. Bu yüzden **rapordaki toplu sayılar tek bir
  üretimden** (entegrasyon makinesi) gelir; üretim tarihi `kanit/olcumler.csv`'de not olarak durur.

## Üç kural (notun nasıl verildiğinden çıkıyor)

1. **Ölçmediğin sayıyı yazma.** Uydurma sayı = o bileşen SIFIR. Her sayı `kanit/olcumler-<isim>.csv`'ye şu
   biçimde girer, sonra Ayberk tek `kanit/olcumler.csv`'de birleştirir:
   `tarih,kisi,bilesen,ne,deger,birim,tekrar,komut,not`
   Claude'a rapor yazdırırken: "yalnız olcumler csv'deki sayıları kullan, olmayan sayı için [ÖLÇÜLMEDİ] yaz".
2. **Her karar = ne yaptık + neden + ölçüm + alternatif.** "Kitte öyleydi" = %40 puan. Alternatif tartışılmışsa %100.
   Rapordaki her karar başlığının sonunda bir satır: *Alternatif: … — şu ölçüm yüzünden seçmedik.*
3. **Herkes her kararı savunur.** Sunumda soru kişiye sorulur. Her md'nin sonunda o kişinin savunacağı
   sorular var; ötekiler de çalışır (Gün 6).

## Puan haritası (100)

Z11 kırılma **20** · Z5 toplu **10** · Z8 akış **10** · Sunum **10** · Z0 mimari **8** · Z3 bölümleme **7** ·
Z10 kalite **7** · Z2 biçim **5** · Z7 Delta **5** · Z12 YZ beyanı+rapor+README **5** · Z6 servis **4** ·
Z1 ölçek **3** · Z4 nesne deposu **3** · Z9 pano **3**

Cezalar: README ile sistem ayağa kalkmazsa Z5 ve Z8 yarıya iner · uydurma kaynak −10 · geç teslim = sıfır.

## Kim ne yapar

| Kişi | Hat | Bileşenler | md |
|---|---|---|---|
| Sude | Depolama + toplu | Z2, Z4, Z5, Z7 (+ Z3'ün toplu tarafı: sıcak nokta ölçümü) | `01-sude.md` |
| Fatih | Akış + servis | Z8, Z6, Z9, Z3 (Kafka bölümleme, CAP/PACELC, idempotentlik) | `02-fatih.md` |
| Ayberk | Ölçek, kalite, kırılma, rapor | Z1, Z10, Z11 derleme, Z0, Z12, README sıfırdan testi, rapor birleştirme | `03-ayberk.md` |

Z0 (mimari şema + garanti tablosu) ve Z11 (kırılma tablosu) **üçümüz birlikte** — Ayberk toplar.

## Takvim

| Gün | Tarih | İş |
|---|---|---|
| 0 | Per 3 – Cum 4 Ara | Kit repoya kopyalanır + push · herkes kendi makinesinde `docker compose up -d` + doğrulama · `kanit/senaryo.txt` · şablon ve 4 soru kesinleşir · **anomali ve susan sensör tanımı yazılır (Fatih)** |
| 1–4 | Cmt 5 – Sal 8 Ara | Üç hat paralel. Her deney biter bitmez rapor parçası `rapor/NN-baslik.md` olarak yazılır |
| 5 | Çar 9 Ara | Tek makinede uçtan uca çalıştırma · kırılma deneyleri · Ayberk README ile sıfırdan kurar |
| 6 | Per 10 Ara | Z0 son hâli (şemada "?" kalmaz, her bileşenin sürümü yazılı) · rapor birleşir (≤25 sayfa) · sunum PDF · YZ beyanı · katkı beyanı · çapraz soru provası |
| 7 | Cum 11 Ara | `git tag teslim` + push · commit kimliği kapağa · SABIS yükleme **gündüz** (23.59'u bekleme) |

Paralel çalışabiliyoruz çünkü aynı grup kodu her makinede aynı dağılımda veri üretir (toplu verinin tarihi
üretildiği güne bağlı — "Ortak tanımlar"a bak). Kod geliştirme her makinede, raporun sayıları Gün 5'te tek makinede.

## Repo düzeni (yönerge Bölüm 7)

```
README.md            sıfırdan çalıştırma (Ayberk son hâlini yazar, herkes kendi komutlarını ekler)
PROJE.md             bu dosya
docker-compose.yml   kitten; değiştirirsek README'de yazılır
is/                  toplu_is.py (Sude) · akis_*.py (Fatih)
analiz/              grafik ve ölçüm betikleri (Ayberk, Sude)
rapor/               NN-baslik.md parçaları → birleşik rapor
kanit/               ortam.png, senaryo.txt, spark-ui-*.png, explain-*.txt, olcumler.csv, kirilma-deneyi.*
```

Çakışmayı önlemek için herkes kendi dosyalarına yazar. Ham veri (büyük dosyalar) repoya **konmaz**;
üretici komutu yazılır.

## Windows notu

`dogrula.sh` PowerShell'de çalışmaz. Yerine:
`docker compose exec araclar python araclar/dogrula.py` ve `docker compose exec spark spark-submit is/dogrula_spark.py`.
WSL belleği için `%UserProfile%\.wslconfig` → `[wsl2]` / `memory=5GB`, sonra `wsl --shutdown`.
Aynı anda tek Spark işi çalıştır (her biri ~1–1,3 GB).

## Kayıt

Karar değiştiğinde buraya bir satır: `tarih · kim · karar · neden`.

- 2026-12-03 · grup · grup kodu B211210088 · grup kararı
- 2026-12-05 · Sude · anomali tanımı ÖNERİSİ toplu işte kullanıldı: `titresim > 1,0` ya da `sicaklik > bölge×saat ortancası + 10 °C` (Fatih onaylar ya da değiştirir) · titreşim 0–0,5 ve 1,5–4,0 olarak iki kümeye ayrılıyor, arası boş (`kanit/anomali-dagilim.txt`)
- 2026-12-05 · Sude · temiz tablo Parquet zstd, `tarih=…/` + her gün tek dosya · ölçümler `rapor/05-depolama.md` Tablo 5.1–5.2
- 2026-12-05 · Sude · grupça karar bekleyen açık konular ve riskler (toplu sayıların hangi üretimden geleceği, eksik `kanit/ortam.png` vb.) → `01-sude.md` en üstteki "Ekibin dikkatine" bölümü
- 2026-12-06 · Fatih · anomali tanımı Sude'nin önerisiyle kesinleşti; susan = 5 dk'da 0 mesaj, kayıplı = ortancanın %80'inden az
