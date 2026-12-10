# 9. Servis deposu ve pano (Z6, Z9)

Betikler `is/a5_servis.py` (ölçüm) ve `analiz/pano.py` (pano). Sayılar `kanit/a5-servis.txt`, `kanit/olcumler-fatih.csv`.

## 9.1 Servis sorusu ve kartın sınırı

Panonun ve bir operatörün sorduğu soru: **"Bu sensörün şu anki durumu ne, son 24 saatte nasıldı?"** Yani sensörün
son 5 dk penceresi ve son 24 saatin 5 dk'lık serisi (288 pencere). Kart: servis sorgusu **p99 ≤ 200 ms**.

Akış hattı (8. bölüm) sonuçlarını MongoDB'de üç koleksiyona yazıyor. Hepsi upsert ile, anahtarlarında tekil (unique)
index var:

| Koleksiyon | Anahtar | İçerik |
|---|---|---|
| `uyarilar` | `(sensor_id, pencere_bas)` | Akış 1: 10 dk pencerede anomali sayısı, son anomali zamanı, gecikme |
| `sensor_durum` | `sensor_id` | Akış 2: sensörün son kesinleşmiş 5 dk penceresi (200 belge) |
| `sensor_durum_gecmis` | `(sensor_id, pencere_bas)` | Akış 2: bütün kesinleşmiş pencereler (servis sorusunun serisi) |

## 9.2 Ölçüm: hangi depo, hangi index

Canlı akışta birkaç saatlik geçmiş birikir; bu, gerçekçi bir ölçüm için az. Bu yüzden ölçüm koleksiyonu
`servis_gecmis`, toplu hattın temiz tablosundaki 14 günlük veriden aynı 5 dk pencereleriyle dolduruldu:
200 sensör × 4.032 pencere = **806.400 belge**. Rastgele sensörlerle aynı sorgu tekrarlandı.

*Tablo 9.1 — Servis sorgusu süresi (son pencere + son 24 saatin serisi)*

| Depo | Sorgu sayısı | p50 | p95 | p99 | p99 ≤ 200 ms |
|---|---|---|---|---|---|
| MongoDB, index yok | 200 | 1.176,9 ms | 2.224,0 ms | 2.916,2 ms | ✗ |
| **MongoDB, `(sensor_id, pencere_bas ↓)` index** | 1.000 | **3,9 ms** | **6,3 ms** | **9,0 ms** | ✓ |
| DuckDB, S3'teki Parquet (temiz tablo) | 50 | 136,7 ms | 165,7 ms | 194,9 ms | ✓ (sınırda) |

**Karar: MongoDB, bileşik index ile.** Index'siz Mongo her sorguda 806 bin belgeyi tarıyor ve p99 sınırı 14 kat
aşıyor. Index, sorguyu tek bir sensörün son 288 belgesini okumaya indiriyor ve p99'u 9 ms'ye düşürüyor; sınırın
yirmide biri. Bileşik index'te alanların sırası önemli: önce eşitlik (`sensor_id`), sonra aralık ve sıralama
(`pencere_bas` azalan). Böylece "son pencere" de "son 24 saat" de index'in tek bir aralığından okunuyor.
*Alternatif: ayrı servis deposu olmadan, DuckDB ile doğrudan S3'teki Parquet'i sorgulamak — p99 194,9 ms ile ancak
sınıra sığıyor. Bu süre 14 günlük veriyle ölçüldü; saklama süresi 365 gün olduğu için veri büyüdükçe süre de büyür
(bunu ölçmedik). Her sorguda S3'ten dosya okunduğu için seçmedik.*

**Bedel:** veri iki yerde (Delta ve Mongo) duruyor. Doğruluk kaynağı Delta; Mongo, akıştan upsert ile beslenen bir
görünüm. Mongo kaybolursa Delta'daki `sensor_durum` tablosundan yeniden yüklenebilir. Index'in yazma bedeli var ama
akış her yığında yalnız o yığında değişen pencereleri yazıyor (`sensor_durum` için 5 dk'da 200 belge); okuma yolu baskın. Akış işinin upsert'i de aynı
anahtarla arandığı için index olmadan her yığında koleksiyon taranırdı. Bu yüzden akış işi açılışta anahtar index'ini
kendisi oluşturuyor; bu index ölçümlerden sonra eklendi ve ölçülmedi.

**Tutarlılık** (6.4): kitte tek Mongo düğümü. Üretimde replika kümesi, yazma `w: majority`, okuma birincil üyeden.

## 9.3 Pano

`analiz/pano.py`, Mongo'dan okuyup her 30 s'de bir `kanit/pano.png`'yi yeniler:
- **Sol:** 200 sensörün son kesinleşmiş 5 dk penceredeki durumu, 20×10 ızgara (normal / kayıplı / susan). Susan ve
  kayıplı sensörlerin numarası kutunun üstünde yazıyor.
- **Sağ:** son 60 dakikada anomali uyarısı veren ilk 15 sensör ve 10 dk penceredeki en yüksek anomali sayısı (Akış 1).

![pano](../kanit/pano.png)

*Şekil 9.1 — Canlı pano: üretici 200 olay/s, akış işi `--mongo` ile çalışırken.*

Pano soruyu tek bakışta cevaplıyor: hangi sensör şu an sessiz, hangisi veri kaybediyor, hangisi anomali gösteriyor.
Bir web arayüzü yerine statik PNG seçtik: kit tek makinede çalışıyor ve dosya yenilendikçe bir görüntüleyicide açık
tutulabiliyor. Panonun her yenilemesi iki Mongo sorgusu yapıyor: `sensor_durum`'un tamamı (200 belge) ve `uyarilar`
üzerinde son 60 dk toplulaştırması. Panonun sorgu süresini ayrıca ölçmedik [ÖLÇÜLMEDİ].
