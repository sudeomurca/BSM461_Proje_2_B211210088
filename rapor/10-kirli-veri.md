# 10. Veri kalitesi ve bulgular (Z10) — kirli veri ve toplu grafikler

> Bu parça Z10'un "kirli veri" ve "iki grafik" kısımlarını içerir. KVKK notu ve bölümün birleştirilmesi rapor
> parçasında (03) yapılır.

Sayım: `is/t4_kirli.py`. Karar `is/ortak_toplu.py` → `temizle()` içinde uygulanır. Toplu iş (`is/toplu_is.py`) her
çalıştığında aynı fonksiyonla temizler. Sayılar `kanit/t4-kirli.txt` ve `kanit/olcumler-sude.csv` dosyalarından.

## 10.x Kirli veri: ne bulduk, ne yaptık

Sayım ham **metin** üzerinden yapıldı, çünkü JSON okunduktan sonra "alan hiç yok" ile "alan var ama `null`" ayırt
edilemez. Bire bir aynı satırlar, satırın md5 özeti üzerinden sayıldı: kitte Spark sürücüsünün belleği 1 GB ve 410 MB'lık
metni doğrudan tekilleştirmeye çalışan ilk denememiz bellek yetersizliğiyle düştü.

*Tablo 10.1 — Ham verideki kusurlar (3.000.000 satır)*

| Alan | Eksik (alan yok) | Boş (`null`) | Toplam | Oran |
|---|---|---|---|---|
| `olay_zamani` | 0 | 0 | 0 | %0,000 |
| `sensor_id` | 570 | 602 | 1.172 | %0,039 |
| `bolge` | 618 | 642 | 1.260 | %0,042 |
| `sicaklik` | 614 | 640 | 1.254 | %0,042 |
| `nem` | 575 | 621 | 1.196 | %0,040 |
| `titresim` | 614 | 580 | 1.194 | %0,040 |

En az bir alanı kusurlu satır: **6.076 (%0,203)**. Bire bir aynı satırın fazladan kopyası: **6.036 (%0,201)**.

*Tablo 10.2 — Kusur başına karar*

| Kusur | Satır | Karar | Neden |
|---|---|---|---|
| Bire bir aynı satır | 6.036 | **at** (fazla kopya) | Aynı ölçümün iki kez yazılması. Tutulsaydı 200 sensörün hepsinin sayımı değişirdi (6.2). |
| `sensor_id` eksik/boş | 1.170 | **karantina** (`s3://islenmis/iot/karantina/`) | Ölçüm hiçbir sensöre ve modele bağlanamıyor, iki toplu soruya da giremiyor. Atmak yerine ayırdık, oranı izlenebilsin. |
| `bolge` eksik/boş | 1.260 | **düzelt** (`sensorler.csv`'den) | Bölge sensörün sabit özelliği. Olaydaki bölge ile `sensorler.csv`'deki bölgenin **uyuşmadığı satır 0**, boyut tablosunda olmayan sensör 0. Düzeltme güvenli. |
| `sicaklik` / `nem` / `titresim` boş | 3.638 | **tut**, değer boş kalır | Satır, sensörün mesaj sayısına (veri kaybı oranı) girmeli. Ortalamalar boş değeri kendiliğinden dışarıda bırakır. Boş titreşim ya da sıcaklık anomali sayılmaz. |

(Karantina 1.172 değil 1.170, çünkü sensörsüz satırlardan 2'si aynı satırın kopyasıydı ve önce tekilleştirme yapıldı.)

Sonuç: temiz tablo **2.992.794 satır** (3.000.000 − 6.036 − 1.170), 14 dosya, 30,1 MB.
*Alternatif: kusurlu her satırı atmak — 3.638 satırın sensör ve zaman bilgisi doğru olduğu hâlde mesaj sayımından
düşerdi ve kayıp oranını yapay olarak artırırdı. Bu yüzden yalnızca sensörü bilinmeyen satırları ayırdık.*

## 10.y Toplu sorulara iki (üç) grafik

Grafikler `analiz/toplu_grafik.py` ile toplu işin küçük sonuç tablolarından çizildi (`analiz/veri/*.csv`). Bulguların
ayrıntısı ve sayıları 7.5'te.

- **Şekil 1** (`kanit/grafik-toplu1-bolge-saat.png`), Toplu 1: Yedi bölgenin hepsinde sıcaklık 03.00'te en düşük,
  15.00'te en yüksek. Günlük genlik her bölgede 8,0 °C, bölgeler yalnızca sabit bir düzeyle ayrışıyor.
- **Şekil 2** (`kanit/grafik-toplu2-model.png`), Toplu 2: TX-200'ün anomali sıklığı öteki modellerin 3,5–3,7 katı.
  Fark 10 sensörlük bir gruptan (sensor-181 … 190) geliyor, kalan TX-200'ler öteki modellerle aynı.
- **Şekil 3** (`kanit/grafik-toplu2-kayip.png`), Toplu 2: 16 sensörün kaybı %5'ten fazla. 6'sı ölçümlerinin
  %35,4–36,7'sini zamana yayılmış biçimde, 10'u %7,1–9,2'sini her saat aynı 5 dakikada susarak kaybediyor.
