# 03 — Ayberk · Ölçek, kalite, kırılma, rapor

> Devam eden kişi için: önce `PROJE.md`, sonra bu dosya. İlk bölümü (ekibin dikkatine) mutlaka oku, sonra
> "İş planı"nda ilk ⬜ satırdan devam et.
> Son güncelleme: 2026-12-11 (teslim günü) · geç veri deneyi yapıldı
>
> Not: Ayberk'in makinesinde Docker WSL yeniden kurulunca sıfırlandı; toplu veri yeniden üretildi (temiz tablo 2.992.812
> satır, Sude'nin üretiminde 2.992.794 — üretim tarihi farklı, PROJE.md "Ortak tanımlar"). Rapordaki toplu sayılar
> Sude'nin üretiminden; `kanit/t4-kirli.txt` ve `olcumler-sude.csv` yedekten eski hâline getirildi.

## ⚠️ Ekibin dikkatine: teslimden önce kapanması gerekenler

Bütün parçalar yönergenin Bölüm 3–7 maddeleriyle karşılaştırıldı. Aşağıdakiler hâlâ açık.

### A. Puanı doğrudan etkileyen eksikler

1. **Z8'in 🔴 geç veri deneyi eksikti** (Adım 11.4: "bir kez kartınızdaki oranla, bir kez `--gec-orani 0.3` ile").
   a3 beş farklı W'yi aynı veriyle ölçtü, ama geç oranını değiştirmedi. Yönerge Z8'de ve Z11'de açıkça bunu istiyor.
   → ✅ 2026-12-11'de yapıldı (Tablo 11.2): kartın oranında W = 8 dk kayıp %0,62; %30'da %3,80 (sınır aşıldı);
   %30 ve W = 10 dk'da %0. Fatih 8.3'e bir atıf ekleyebilir ("oran %30'a çıkınca W = 8 dk %3,80 atıyor, bkz. 11.2").
2. **`kanit/kirilma-deneyi.*` adı.** Yönerge Bölüm 7 bu adı istiyor. Geç veri deneyi `kanit/kirilma-deneyi-gec-orani.txt`
   olarak bu adla yazılıyor. Öteki kanıtlar (`kirilma-akis.txt`, `kesme-deneyi.txt`) yerinde kalıyor, 11. bölüm
   hepsine atıf yapıyor.
3. **README sıfırdan denemesi (Adım 17)** ✅ 2026-12-11'de boş bir klona (`BSM461-sifirdan`) yapıldı; bütün adımlar
   hatasız çalıştı. README'ye dört not eklendi: `senaryo.txt` yönlendirmesi, `sensor_durum` için ~20 dk bekleme,
   ikinci klasörden önce `down -v`, Ctrl+C zamanlaması. İmajlar önbellekte olduğu için imaj indirme denenmedi.
   Not: makinedeki kit verisi artık bu denemenin verisi (asıl `kanit/` dosyaları değişmedi).
4. **Rapordaki her sayı `kanit/olcumler.csv`'de olmalı** (Adım 16.5). Kırılma sayıları yalnız `kirilma-akis.txt`
   metnindeydi; `analiz/z11_kayit.py` bunları kaynağıyla kaydediyor. Herkes son ölçümden sonra
   `analiz/olcumler_birlestir.py`'yi bir kez daha çalıştırmalı.

### B. Eksik kaynaklar

- **H01 (eşik tablosu)** proje dosyalarında yok. Z1 "H1'in eşik tablosuyla karar verin" diyor. 4.4'te H06'daki
  aktarımla yazdım, yeri `[H01 GEREKLİ]` ile işaretli. H02, H03 (Sude atıf yapıyor), H07 ve H11 de yok; kaynakçadaki
  bölüm numaraları ders notlarından kontrol edilmeli.

### C. Raporda doldurulacak yerler (`[DOLDURULACAK]`, `[ÖLÇÜLECEK]`)

- Kapak: soyadlar, öğrenci numaraları, teslim commit'i (`git rev-parse teslim`).
- 12. bölüm: Sude ve Fatih'in YZ beyanı satırları. **Tahmin yazmayın**, ne kullandıysanız onu yazın.
- 13. bölüm: üç imza.

## Sorumluluk ve durum

| Bileşen | Puan | Durum | Rapor parçası | Kanıt |
|---|---|---|---|---|
| Z0 mimari + garanti tablosu | 8 | ✅ son hâl (şemada "?" yok, sürümler yazılı) | `rapor/03-mimari.md` | `docker-compose.yml`, `kanit/ortam.txt` |
| Z1 ölçek | 3 | ✅ (H01 atfı bekliyor) | `rapor/04-olcek.md` | `kanit/z1-olcek.txt` |
| Z10 KVKK notu + bölüm düzeni | (7'nin parçası) | ✅ | `rapor/10-kvkk.md` (+ Sude'nin `10-kirli-veri.md`) | — |
| Z11 kırılma derlemesi | 20 | ✅ 15 kırılma noktası, 7'si denendi (K5 dahil) | `rapor/11-kirilma.md` | `kanit/kirilma-*.txt`, `kanit/kesme-deneyi.txt` |
| Z12 YZ beyanı | (5'in parçası) | 🟡 Sude/Fatih satırları bekliyor | `rapor/12-yz-beyani.md` | — |
| Kapak, özet, katkı, ekler, kaynakça | — | 🟡 doldurulacak yerler var | `rapor/01`, `02`, `13`, `14` | — |
| `kanit/olcumler.csv` | — | ✅ betik hazır | — | `analiz/olcumler_birlestir.py` |
| README → 6. bölüm | — | ✅ | `README.md` | — |
| README sıfırdan denemesi | (Z5, Z8 yarı puan riski) | ✅ bütün adımlar geçti | `README.md` notları | — |
| Rapor birleştirme → PDF (≤ 25 sayfa) | — | 🟡 taslak PDF hazır, doldurulacak yerler bekliyor | `BSM461_Proje_2_B211210088.pdf` | `analiz/rapor_birlestir.py` |

## İş planı

| # | İş | Çıktı | Durum |
|---|---|---|---|
| 1 | Bütün projeyi, yönergeyi ve H04–H10 sunumlarını okumak; eksik listesi | bu dosyanın ilk bölümü | ✅ |
| 2 | Z1 hesap betiği | `analiz/z1_olcek.py`, `kanit/z1-olcek.txt` | ✅ |
| 3 | Z0 son hâl | `rapor/03-mimari.md` | ✅ |
| 4 | Z1, Z10 KVKK, Z11, Z12, kapak, özet, katkı, ekler | `rapor/01`, `02`, `04`, `10-kvkk`, `11`–`14` | ✅ taslak |
| 5 | Ölçüm birleştirme ve Z11 sayılarının kaydı | `analiz/olcumler_birlestir.py`, `analiz/z11_kayit.py` | ✅ |
| 6 | **Geç veri deneyi** (K5) + veri örneği | `kanit/kirilma-deneyi-gec-orani.txt`, `kanit/veri-ornek.txt` | ✅ |
| 7 | Tablo 11.2 ve Ek B'yi deneyin sayılarıyla doldurmak, `olcumler_birlestir.py` | `rapor/11`, `rapor/14` | ✅ |
| 8 | README sıfırdan denemesi (boş klasör, `down -v` → README sırası) | sonuç README'ye bir satır | ✅ |
| 9 | Rapor birleştirme (sıra: 01 … 14, 10. bölüm 10-kvkk → 10-kirli-veri) → PDF, ≤ 25 sayfa, 11 punto | PDF | 🟡 taslak |
| 10 | `git tag teslim` + push, commit kimliği kapağa, SABIS (gündüz) | — | ⬜ |

## Kararlar (ölçüm + alternatif)

1. **Kapasite tepeye göre (400 olay/s), depolama ortalamaya göre.** Ölçüm: tepe yükte akış yığını tetiği aştı
   (ortanca 23,9 s, en çok 75,5 s). *Alternatif: ortalamaya göre — tepe saatte 600 s uyarı sınırı aşılır.*
2. **1× için tek makine yeter, ama erişilebilirlik için Kafka ve Mongo 3 düğüm.** Hacim 0,91 TB/yıl JSON, 72,6 GB
   Parquet. İlk tıkanan: akış işinin yazma tarafı, Kafka değil (tepe yük tek üreticinin %1'i).
3. **10×'te nesne deposu ve Spark kümesi, 100×'te her katman dağıtık** (Tablo 4.3).
4. **KVKK: veride kişisel veri yok, modele kişisel alan eklemedik.** *Alternatif: `sensor_id`'yi hash'lemek —
   koruma sağlamaz, bulguları okunmaz yapar.*
5. **Geç veri deneyi iki ayrı konuyla, aynı anda.** Aynı süre ve aynı hız koşulu böyle sağlanıyor; mevcut
   `sensorler` konusuna ve Fatih'in a3 kanıtlarına dokunulmuyor (a1 betiği `kanit/a1-kafka.txt`'i yeniden yazdığı
   için onu çalıştırmıyorum; ölçümü `analiz/z11_gec_veri.py` kendisi yapıyor).

## Ne nerede

| Dosya | Ne yapar |
|---|---|
| `analiz/ortak_ayberk.py` | `olcum()` → `kanit/olcumler-ayberk.csv` (Sude ve Fatih'inkiyle aynı biçim), `tr()`, `kanit_yaz()` |
| `analiz/z1_olcek.py` | Z1 tablosu (1×, 10×, 100×), girdileri ötekilerin csv'sinden okur |
| `analiz/z11_kayit.py` | Kanıt metinlerindeki kırılma sayılarını ölçen kişinin adıyla csv'ye kaydeder |
| `analiz/z11_gec_veri.py` | Geç veri deneyinin özeti: üretici gönderilen ↔ Kafka ↔ akışın okuduğu ↔ watermark'ın attığı |
| `analiz/veri_ornek.py` | Ek B için Kafka'dan 5 olay |
| `analiz/olcumler_birlestir.py` | `kanit/olcumler-*.csv` → `kanit/olcumler.csv` |

## Savunacağım sorular (herkes çalışır)

1. **Sisteminizin hacmi ne?** 200 olay/s × 143,5 bayt × 86.400 = 2,48 GB/gün, 365 günde 0,91 TB JSON, Parquet zstd
   ile 72,6 GB. Olay boyutu ve sıkıştırma ölçüldü (5.1), gerisi çarpım.
2. **Ortalamaya mı tepeye mi göre planladınız?** Akış kapasitesi tepeye. Kitte 400 olay/s'de yığın tetiği aştı,
   uyarı en yoğun saatte gecikir. Depolama ortalamaya, çünkü saklanan hacim günlük toplam.
3. **Tek makine mi dağıtık mı?** 1×'te hacim olarak tek makine. İlk tıkanan Kafka ya da disk değil, akış işinin
   Delta + Mongo yazımı. 10×'te ham veri 9 TB/yıl → nesne deposu, akış 4.000 olay/s → küme.
4. **100 katında ne değişir?** 90,5 TB/yıl ham, Kafka 7 günde 1,74 TB (RF 3 ile 5,2 TB), tepe yük tek üreticinin
   %98'i → çok üretici, çok broker, Mongo sharding (monoton anahtar değil, hash'li `sensor_id`).
5. **Garanti tablonuzda Toplama → Kuyruk satırı?** Kitte 1 kopya, üretimde 3 + `min.insync.replicas = 2`. Sıra
   yalnız bölüm içinde, anahtar `sensor_id` olduğu için sensör başına korunuyor (birden çok bölüme düşen sensör 0).
   Bölünmede yazma reddedilir: C'yi seçiyoruz.
6. **Sistem nerede kırılır?** En zayıf iki nokta: tepe yükte akış işinin yazması (K1) ve her şeyin tek kopya olması
   (K4, K12). Denenen altı kırılmanın hiçbirinde veri kaybolmadı ya da çift sayılmadı (Kafka'dan yeniden sayımla
   0 fark), çıplak Parquet hariç (K6, bu yüzden Delta).
7. **Geç veri %30'a çıkınca ne oldu?** W = 8 dk ile atılan olay %0,62'den %3,80'e çıktı, sınır (%1) 3,8 kat aşıldı. W = 10 dk ile %0, ama susan uyarısı 900 s ve durum %26 büyük (Tablo 11.2). Sabit W ile kayıp sınırı ve uyarı süresi birlikte
   tutmaz. Çözüm W'yi büyütmek değil, geç olayları yan çıktıya alıp toplu hatta düzeltmek.
8. **KVKK?** Veride kişiyi tanımlayan alan yok (6698 md. 3). Sensör bir eve kurulur ya da sahip bilgisi eklenirse
   kişisel veriye dönüşür. O zaman sahip tablosu ayrı ve kısıtlı tutulur.
9. **Kitin sadeleştirmeleri?** Tablo 3.3: tek Kafka, tek S3, `local[*]` Spark, yerel checkpoint, tek Mongo, ham veri
   Kafka'dan değil üreticiden, güvenlik kapalı.
10. **Yapay zekâyı nerede kullandın?** Betik ve metin taslakları (12. bölüm). Sayılar ölçümden, kararlar ölçümle.
