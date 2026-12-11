# Kaynakça

Rapor parçalarında atıf yapılan her kaynak (yönerge Bölüm 6: "kaynak gösterilen her yer kaynakçada bulunsun").

1. BSM461 Dönem Projesi Ödev Yönergesi, Dr. Öğr. Üyesi Sümeyye Kaynak, 2026-2027 Güz.
2. BSM461 Dönem Projesi Başlangıç Kiti, README.md — https://github.com/sumeyyekaynak/bsm461-proje-kit (§8 bilinçli sadeleştirmeler).
3. BSM461 Hafta 1 Ders Notu — Veri Tek Makineye Sığmadığında (§7 Tek Makine 2026'da Nereye Kadar Gider?, eşik tablosu).
4. BSM461 Hafta 2 Ders Notu — Tek Makinenin Sınırı: Bellek, Biçim ve Sütunlu Depolama (§7 Parquet Anatomisi, §8 Pushdown, §9 Sıkıştırma Kodekleri ve Bölünebilirlik).
5. BSM461 Hafta 3 Ders Notu (§2 idempotentlik, §3 Bölümleme).
6. BSM461 Hafta 4 Ders Notu ve sunumu (§5 Küçük Dosya Problemi, §6 Nesne Deposu, §7 Demo; Tuzak Köşesi).
7. BSM461 Hafta 5 Ders Notu ve sunumu (§3 Shuffle, §4 Combiner, §5 Join Desenleri, §5.2 broadcast join, §6 Veri Çarpıklığı; Tuzak Köşesi).
8. BSM461 Hafta 6 Ders Notu ve sunumu (§4 İş, Aşama, Görev; §5 DataFrame, Catalyst ve explain(); Tuzak Köşesi — Demo 5).
9. BSM461 Hafta 8 sunumu — NoSQL, servis deposu ve arama (Tuzak Köşesi).
10. BSM461 Hafta 9 sunumu — Tablo biçimleri, Delta Lake (Tuzak Köşesi — tablo biçimi).
11. BSM461 Hafta 10 sunumu — Olay günlüğü: Kafka (Saklama süresi; Üretici — acks ayarı; Tuzak Köşesi — olay günlüğü).
12. 6698 sayılı Kişisel Verilerin Korunması Kanunu, md. 3 — https://www.kvkk.gov.tr

> Hafta 7 ve Hafta 11 rapor parçalarında adıyla anılıyorsa (ör. "H7", "H11") onlar da buraya eklenmeli. [KONTROL]

---

# Ek A — Ortam kanıtı

`./dogrula.sh --tam` çıktısının ekran görüntüsü: `kanit/ortam.png` (metni: `kanit/ortam.txt`, 2026-12-10). Çıktıda
❌ yok; Elasticsearch açılmadığı için ➖. Kafka 4.0.0, SeaweedFS 4.48, Spark 3.5.3, MongoDB 7.0.48.

![ortam](../kanit/ortam.png)

*Şekil A.1 — Ortam doğrulaması*

# Ek B — Veri sözlüğü ve üreticinin dört kusuru

*Tablo B.1 — Olay alanları (Kafka konusu `sensorler` ve `s3://ham/iot/`)*

| Alan | Tip (Spark şeması) | Anlamı | Verimizde gözlenen | Örnek değer |
|---|---|---|---|---|
| `olay_zamani` | metin → timestamp (UTC) | Ölçümün alındığı an (olay zamanı) | Toplu: 2026-11-21 … 2026-12-04 | `2026-12-11T10:20:44.728Z` |
| `sensor_id` | metin | Sensör kimliği | 200 sensör, `sensor-001` … `sensor-200` | `sensor-121` |
| `bolge` | metin | Sensörün bulunduğu coğrafi bölge | 7 bölge (Tablo 7.2) | `Akdeniz` |
| `sicaklik` | double, °C | Sıcaklık | Bölge ortalamaları 7,29–36,57 °C (Tablo 7.2) | `33.71` |
| `nem` | double, % | Bağıl nem | Dağılımı [ÖLÇÜLMEDİ]; 5 örnekte 41,9–62,8 | `41.9` |
| `titresim` | double | Titreşim şiddeti | p50 0,200 · p99 0,326 · anomalide 1,5–4,0 (`kanit/anomali-dagilim.txt`) | `0.143` |

Örnek değerler `kanit/veri-ornek.txt`'teki ilk olaydan (Kafka konusu `sensorler-gec05`, değiştirilmeden). Ham olay:
`{"olay_zamani": "2026-12-11T10:20:44.728Z", "sensor_id": "sensor-121", "bolge": "Akdeniz", "sicaklik": 33.71, "nem": 41.9, "titresim": 0.143}`

*Tablo B.2 — Boyut tablosu `s3://ham/boyut/iot/sensorler.csv` (200 satır)*

| Alan | Tip | Anlamı | Verimizde |
|---|---|---|---|
| `sensor_id` | metin | Join anahtarı | 200 sensör |
| `bolge` | metin | Bölge (olaydaki eksik bölge buradan doldurulur) | Olaydaki bölgeyle uyuşmayan satır 0 (10.2) |
| `model` | metin | Sensör modeli | 5 model: TX-200, TX-100, SN-10, KM-5, SN-12 (Tablo 7.3) |
| `kurulum_yili` | tam sayı | Kurulum yılı | — |

*Tablo B.3 — Üreticinin bilerek eklediği dört kusur ve verimizdeki karşılığı (Adım 3.4)*

| Kusur | Verimizde | Kanıt |
|---|---|---|
| Çarpık anahtar | **Bulunmadı.** En çok ölçüm gönderen sensörün payı %0,52 (eşit pay %0,50), en çok ÷ ortanca 1,027. iot şablonunda sensörler eşit seçiliyor; dengesizlik yalnız az değerli anahtarlarda hash çakışmasından (bölge 2,14) | Tablo 6.1, `kanit/t3-sicak.txt` |
| Geç olay | Kafka'da mesajların %4,99'u 30 s'den fazla geç, en çok 600 s (kart: %5, 10 dk). `--gec-orani 0.3` ile %29,92 | `kanit/a1-kafka.txt`, `kanit/kirilma-deneyi-gec-orani.txt` |
| Tekrar eden olay | Toplu: 6.036 bire bir kopya (%0,201). Akış: 916 mesaj | `kanit/t4-kirli.txt`, `kanit/a1-kafka.txt` |
| Kirli kayıt | En az bir alanı eksik/boş 6.076 satır (%0,203); `sensor_id`'siz 1.172 | Tablo 10.1, `kanit/t4-kirli.txt` |

# Ek C — Ek ölçümler

- Z1 hesap tablosunun tamamı: `kanit/z1-olcek.txt`.
- Bütün ölçümler tek dosyada: `kanit/olcumler.csv` (`analiz/olcumler_birlestir.py` ile kişi dosyalarından birleşir).
