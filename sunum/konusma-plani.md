# Sunum konuşma planı (10 dk sunum + 2 dk soru, yönerge 8.2)

| Dakika | Slayt | Kim | Ne söylenecek (kısa) |
|---|---|---|---|
| 0:00–1:30 | 1 Omurga şeması | Ayberk | Soldan sağa her kutuda ne var. Neden Kafka (yeniden oynatma), neden Mongo (p99 9,0 ms). Alt sıra: toplu hat. Tam bir kez nasıl sağlanıyor, kill -9 → 0 fark. |
| 1:30–2:00 | 2 Kart, sorular, ölçek | Ayberk | Kartın sınırları; dört soru tek cümleyle; yılda 0,91 TB JSON → 72,6 GB Parquet, tek makine yetiyor. |
| 2:00–3:30 | 3 Karar 1: Parquet zstd + Delta | Sude | 12,5 kat küçük, 3,7 kat hızlı; zstd snappy'den %25,5 küçük; kesme deneyi: Parquet 0 satır, Delta sağlam. |
| 3:30–5:00 | 4 Karar 2: W = 8 dk | Fatih | Kartın iki koşulu birlikte tutmuyor; kaybı koruduk (%0,65), susan uyarısı 780 s; neden yanlış alarm daha pahalı. |
| 5:00–7:00 | 5 Canlı gösterim | Fatih | Üç terminal; pano + Spark UI + Mongo. Aksarsa ekran kaydı. Akışı sunumdan ~20 dk önce başlat. |
| 7:00–8:15 | 6 Geç veri patlaması (K5) | Ayberk | %5 → %30: kayıp %0,62 → %3,80; W = 10 dk %0 ama 900 s. Neye bakınca, gerçekte ne yapardık. |
| 8:15–9:00 | 7 Öteki kırılmalar | Ayberk | K1 en zayıf nokta; K2–K4 kayıp yok; tek kopya riski ve üretim karşılığı. |
| 9:00–10:00 | 8 Bulgu: TX-200 | Sude | Model farkı 10 sensörden geliyor (181–190); kalan 15 TX-200 binde 3,06. |
| 10:00–12:00 | 9 Sorular | Hepsi | Soru kişiye yöneltilebilir; herkes her kararı açıklayabilmeli. |

Süreler: Ayberk ~4 dk, Fatih ~3,5 dk, Sude ~2,5 dk. 10. dakikada sunum kesilir.

Prova soruları (herkes cevaplayabilmeli): Neden W = 8 dk, 5 değil? · Neden zstd? · Neden Delta, çıplak Parquet değil?
· Anahtar neden sensor_id, kaç bölüm? · Tam bir kez hangi üç parçayla? · Mongo durunca neden akış duruyor (C mi A mı)?
· Neden broadcast join? · Index'siz p99 kaç (2.916 ms)? · Akış 1 neden update, Akış 2 neden append?

Slaytları yeniden üretmek: `sunum/sunum.html`'i Chrome'da aç → Yazdır → PDF olarak kaydet (kenar boşluğu yok, arka plan grafikleri açık).
