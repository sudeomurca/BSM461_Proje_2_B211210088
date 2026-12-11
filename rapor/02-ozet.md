# 2. Özet

**Sorularımız.**
- **Akış 1 (eşik):** Son 10 dakikada anomali gösteren sensör hangisi? (anomali: `titresim > 1,0` ya da sıcaklık >
  bölge×saat ortancası + 10 °C)
- **Akış 2 (eğilim):** 5 dakikalık pencerede hiç mesaj göndermeyen (susan) ya da beklenenden az gönderen (kayıplı)
  sensör hangisi?
- **Toplu 1:** Bölgeye ve günün saatine göre sıcaklık deseni nasıl?
- **Toplu 2:** Model bazında anomali sıklığı ve sensör başına veri kaybı oranı nedir?

**Ne kurduk.** 200 sensörün olayları Kafka 4.0'a (`sensorler`, 3 bölüm, anahtar `sensor_id`) yazılıyor. Spark 3.5
Structured Streaming iki akış sorusunu W = 8 dk watermark ile cevaplıyor, sonuçları Delta Lake'e ve MongoDB'ye
**tam bir kez** yazıyor. Python panosu her 30 s'de Mongo'dan yenileniyor. Toplu hatta 14 günlük 3.000.000 olay S3'ten
okunuyor, temizleniyor, `sensorler.csv` ile join ediliyor ve Delta tablolarına toplulaştırılıyor. Her karar ölçümle
verildi. Bütün ölçümler `kanit/olcumler.csv`'de.

**En önemli üç bulgu.**
1. **Arızalı grup modelin tamamı değil.** TX-200'ün anomali sıklığı öteki modellerin 3,5–3,7 katı (binde 10,94).
   Ama fark 25 sensörden 10'undan (sensor-181 … 190) geliyor, kalan 15 TX-200 binde 3,06 ile ötekilerle aynı (7.5).
2. **İki ayrı veri kaybı türü var.** 10 sensör her saat aynı 5 dakikada tamamen susuyor (%7,1–9,2 kayıp). 6 sensör
   susmadan ölçümlerinin %35,4–36,7'sini kaybediyor. Akış hattı ikisini de ayırt etti: susan 4/4, kayıplı 30/30,
   yanlış sınıflama yok (7.5, 8.7).
3. **Kartın iki koşulu birlikte tutmuyor.** 600 s uyarı sınırına sığan en büyük watermark (5 dk) olayların %2,18'ini
   atıyor (sınır %1). Kayıp sınırını koruyup susan sensör uyarısında süreden ödün verdik: W = 8 dk, kayıp %0,65,
   uyarı 780 s (8.3).
