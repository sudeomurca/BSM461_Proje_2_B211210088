# 01 — Sude · Depolama + toplu hat

> Devam eden kişi için: önce `PROJE.md`, sonra bu dosya. İlk bölümü (ekibin dikkatine) mutlaka oku, sonra
> "Devir notu"ndan devam et.
> Son güncelleme: 2026-12-05

## ⚠️ Ekibin dikkatine: açık konular, riskler, zayıf noktalar

Toplu hat (Z2, Z4, Z5, Z7, Z3 ve Z10'un toplu tarafı) yönergedeki her maddeyle karşılaştırıldı. Bildiğimiz bir eksik
yok. Ama aşağıdakiler ya grubun ortak kararı ya da puanı grup düzeyinde etkileyebilecek konular.

### A. Grupça karar verilmesi gerekenler

1. **Rapordaki toplu sayılar hangi üretimden gelecek? (en önemlisi)** Üretici veriyi "bugünden geriye" yazar.
   Başka bir gün üretilen veride desenler aynı kalır (arızalı grup, susan sensörler), ama tam sayılar değişir (ör.
   6.036 tekrar, 2.992.794 satır), çünkü üreticinin rastgele adımları tarihe bağlıdır. `PROJE.md` "toplu sayılar tek
   üretimden" diyor. İki yol var:
   - (a) Bu üretim kullanılır (2026-12-05, veri 2026-11-21 … 12-04, `kanit/uretim-toplu.txt`). Rapor parçaları hazır.
   - (b) Gün 5'te entegrasyon makinesinde README → "4. Toplu hat" sırayla yeniden çalıştırılır (yaklaşık 7 dk) ve
     `rapor/05`, `06`, `07`, `10`'daki bütün sayılar yeni `kanit/olcumler-sude.csv` ile tek tek güncellenir.
     Güncellenmezse rapor ile kanıt uyuşmaz. Bu da "ölçülmemiş sayı" sayılabilir (o bileşen sıfır).
   Öneri: (a). Akış hattının sayıları zaten canlı ölçümden geliyor, toplu sayılarla tarih bağı yok.
2. **Anomali tanımı, şablon ve 4 soru** `PROJE.md`'de hâlâ "taslak/öneri" olarak duruyor. Anomali tanımı veriden
   çıkarıldı (aşağıda "Ortak tanımlar"). Değiştirilirse `toplu_is.py --titresim-esik … --sicaklik-sapma …` yeniden
   çalışır ve 7. bölümdeki sayılar güncellenir. Akış hattı aynı tanımı kullanmalı, yoksa iki hat farklı şeyi
   "anomali" sayar.
3. **`kanit/ortam.png` yok.** Yönerge `dogrula.sh --tam` çıktısının ekran görüntüsünü istiyor (Adım 2, rapor eki).
   Repoda yalnız çekirdek denetiminin metni var (`kanit/ortam-cekirdek.txt`), Spark tarafı yok. Biri README → 2.
   bölümdeki iki doğrulama komutunu çalıştırıp ekranın görüntüsünü `kanit/ortam.png` olarak eklemeli.
4. **`kanit/olcumler.csv`** yönergedeki dosya adı. Herkesin `olcumler-<isim>.csv` dosyası bunda birleşmeli (03).
5. **Z3'ün çoğaltma kısmı** (her bileşen kaç kopya, üretimde kaç olmalı) S3 ve Delta'yı da kapsar. Z0 garanti
   tablosuyla birlikte yazılmalı. Kitte S3 tek düğüm, çoğaltma yok (KIT_README §8). Z3'ün Kafka ve CAP/PACELC kısmı 02'de.
6. **Grafikler:** `PROJE.md` Toplu 2 grafiğini 03'e vermişti. Toplu sorulara üç grafik zaten çizildi
   (`kanit/grafik-*.png`). Aynı işi iki kez yapmayalım. Son veriyle yeniden çizmek tek komut (README → 4. bölüm, 7. adım).

### B. Grup düzeyinde puanı etkileyebilecek riskler

- **README sıfırdan çalışmazsa Z5 ve Z8 yarıya iner.** Toplu kısım bu makinede README sırasıyla iki kez baştan
  çalıştırıldı ve iki seferde aynı sonuçlar çıktı. Ama yönergeye göre son denemeyi kodu en az yazan üye, boş bir
  klasörde yapmalı (Gün 5).
- **Yapay zekâ kullanım beyanı zorunlu** (yönerge Bölüm 10): hangi araç, hangi adımda, ne kadarı. Herkes kendi
  kısmı için bunu 03'e bildirmeli. Yönerge "beyan etmemek, kullanmaktan daha ağır" diyor.
- **Sunumda soru kişiye sorulur.** Toplu hatla ilgili sorular ve cevapları bu dosyanın sonunda. Herkes çalışmalı.
- **Kaynakça:** rapor parçalarında atıf yapılan her ders notu kaynakçada olmalı. Liste aşağıda.
- **Teslim etiketi** (`git tag teslim`) 11 Aralık gündüz atılmalı. Etiketten sonra yapılan değişiklik değerlendirilmez.

### C. Toplu hattın zayıf noktaları (sunumda sorulursa dürüst cevap)

- **zstd ↔ gzip:** fark ölçülemeyecek kadar küçük çıktı (boyut %1,9, sorgu süresi aynı). zstd'yi seçmemizin ölçülmüş
  dayanağı snappy'ye karşı %25,5 küçüklük. gzip'e karşı ölçülmüş bir üstünlüğü yok. Raporda böyle yazıyor.
- **Performans kazancı küçük:** broadcast kararı shuffle'ı %86,6 azalttı, ama süre yalnız %7,6 (ortancada %10) kısaldı.
  Neden: kitte Spark tek makinede, shuffle ağdan geçmiyor. Kazanç kümede büyür. Bu iki ayrı çalıştırmada da tekrarlandı.
- **Süreler saniyenin altında ve gürültülü:** arada sapan tek tur var (ör. 1,05 s). Kararları süreden çok bayt ve dosya
  sayısına dayandırdık. Bütün tekil süreler `kanit/olcumler-sude.csv` → `not` sütununda.
- **Kesme deneyi:** Ctrl+C tuşu basılmadı. Ctrl+C'nin gönderdiği sinyalin aynısı (SIGINT) başka bir terminalden
  gönderildi. Etkisi aynı, raporda da böyle yazıyor.
- **Kanıt dosyaları ve kod sürümü:** kanıtlar 2026-12-05 ölçümleri. Temizleme sonradan `toplu_is.py`'ye taşındı.
  Taşımadan sonra yeniden çalıştırıldı ve sonuçlar bayt bayt aynı çıktı. Spark UI görüntüleri de taşımadan önceki
  çalıştırmadan, görüntülenen aşamalar aynı kod parçası.
- **Rapor parçaları taslak:** tablo numaraları bölüme göre (Tablo 5.1 …). Sayfa sınırı (25), yazı tipi ve şekil
  numaraları birleştirmede ayarlanmalı.

## Sorumluluk ve durum

| Bileşen | Puan | Durum | Rapor parçası | Kanıt |
|---|---|---|---|---|
| Z2 dosya biçimi | 5 | ✅ bitti | `rapor/05-depolama.md` §5.1 | `kanit/t1-bicim.txt` |
| Z4 nesne deposu | 3 | ✅ bitti | `rapor/05-depolama.md` §5.2 | `kanit/t2-duzen.txt` |
| Z7 tablo biçimi | 5 | ✅ bitti | `rapor/05-depolama.md` §5.3 | `kanit/t5-delta.txt`, `kanit/kesme-deneyi.txt` |
| Z5 toplu işleme | 10 | ✅ bitti | `rapor/07-toplu-hat.md` | `kanit/toplu-is.txt`, `explain-1.txt`, `explain-2.txt`, `performans-karari.txt`, `spark-ui-*.png` |
| Z3 toplu tarafı | — | ✅ bitti | `rapor/06-bolumleme-toplu.md` | `kanit/t3-sicak.txt` |
| Z10 kirli veri + grafikler | — | ✅ bitti | `rapor/10-kirli-veri.md` | `kanit/t4-kirli.txt`, `kanit/grafik-*.png` |

Bütün ölçümler: `kanit/olcumler-sude.csv` (PROJE.md'deki biçimde; betikler kendiliğinden yazar, aynı ölçüm yeniden
alınınca satırın yerine geçer). Komutlar ve çalıştırma sırası: `README.md` → "4. Toplu hat".

## Ne nerede

**Betikler** (`is/`, hepsi `docker compose exec spark spark-submit is/<ad>.py`):
`t1_bicim.py` (Z2) → `t2_duzen.py` (Z4) → `t3_sicak.py` (Z3) → `t4_kirli.py` (Z10 sayımı) →
`toplu_is.py --sablon iot --olc` (Z5: temizleme + join + toplulaştırma + Delta; `--tahmin` boyut tahmini) →
`t5_delta.py` (+ `--hazirla`, `--yaz delta|parquet` Ctrl+C ile, `--kontrol`) (Z7).
Temizleme kararı tek yerde: `is/ortak_toplu.py` → `temizle()` (t4 ve toplu_is aynı fonksiyonu çağırır).
Grafikler `analiz/toplu_grafik.py` (README'deki `docker compose run` komutuyla).
Kanıt dosyaları 2026-12-05 ölçümleridir. Temizleme sonradan `toplu_is.py`'ye taşındı. Taşımadan sonra iki betik yeniden
çalıştırıldı ve bütün sonuç tabloları ile `t4-kirli.txt` bayt bayt aynı çıktı.

**S3'teki tablolar:**

| Yol | İçerik |
|---|---|
| `s3a://islenmis/iot/temiz/` | temiz olaylar · Parquet zstd · `tarih=…/` (her gün tek dosya) · 2.992.794 satır |
| `s3a://islenmis/iot/karantina/` | `sensor_id`'siz 1.170 satır |
| `s3a://tablolar/iot/olaylar` | temiz olaylar · Delta · 2 sürüm (13 gün + son gün) |
| `s3a://tablolar/iot/toplu1_bolge_saat` | Toplu 1 · Delta · 7 bölge × 24 saat |
| `s3a://tablolar/iot/toplu2_sensor` | Toplu 2 · Delta · sensör başına ölçüm, anomali, kayıp oranı, model |
| `s3a://tablolar/iot/toplu2_model` | Toplu 2 · Delta · model özeti |

Temiz tablonun sütunları: `olay_zamani` (timestamp, UTC), `sensor_id`, `bolge`, `sicaklik`, `nem`, `titresim`,
`saat_tr` (Türkiye saati, 0–23), `tarih` (UTC günü, bölüm sütunu).

## Ortak tanımlar için veriden çıkanlar (02 ve 03 kullanır)

- **Anomali (öneri, toplu işte kullanılıyor):** `titresim > 1,0` YA DA `sicaklik > bölge×saat ortancası + 10 °C`.
  Dayanak `kanit/anomali-dagilim.txt`: titreşim 0–0,5 ve 1,5–4,0 olarak iki kümeye ayrılıyor, arası boş. Normal
  titreşimli ölçümlerde en büyük sıcaklık sapması 5,17 °C. Akış hattı aynı eşikleri kullanmalı. Değiştirilirse
  `toplu_is.py --titresim-esik … --sicaklik-sapma …` ile yeniden çalıştırılır.
- **Susan sensör:** veride iki ayrı kayıp türü var (`rapor/07-toplu-hat.md` Tablo 7.4):
  - 10 sensör (19'un katları: 019, 038, …, 190) her saat **aynı 5 dakikada hiç mesaj göndermiyor** (sensöre göre
    farklı dilim). Kayıpları %7,1–9,2. 5 dk pencerede "0 mesaj" koşulu bunları yakalar.
  - 6 sensör (31'in katları: 031, 062, 093, 124, 155, 186) susmuyor, mesajlarının %35–37'sini zamana yayılmış biçimde
    kaybediyor. Bunlar ancak "beklenenden az mesaj" koşuluyla görünür. Beklenen = sensör başına ortanca.
- **Arızalı grup:** sensor-181 … 190 (hepsi TX-200), anomali oranı %2,1–2,5. Ötekiler ≤ %0,41.

## Devir notu (sıradaki kişiye)

**Fatih (akış hattı, 02) için:**
1. `git pull`, sonra `docker compose up -d` ve README'deki doğrulama. Toplu verinin üretilmiş olması akış hattı için
   gerekmez.
2. Anomali ve susan sensör tanımlarını yukarıdaki veriyle karşılaştırıp `PROJE.md` → "Ortak tanımlar"a yaz.
   Toplu işin kullandığı öneri `PROJE.md` → "Kayıt"ta duruyor.
3. Akış çıktısını Delta'ya yazarsan (`--cikti s3`), atomik teslim ve yeniden başlatma gerekçesi için §5.3'teki kesme
   deneyine atıf yapabilirsin.
4. `rapor/06-bolumleme-toplu.md` yalnız toplu tarafı içeriyor. Kafka bölüm anahtarı, çoğaltma ve CAP/PACELC kısmını
   ekleyince 6. bölüm tamamlanır. Toplu ölçümde sensörler arasında sıcak anahtar çıkmadı: `sensor_id` için en çok ÷
   ortanca 1,027. Kafka anahtarı `sensor_id` için bu iyi haber.

**Ayberk (ölçek, kalite, kırılma, rapor, 03) için:**
1. **Z1 girdileri:** olay başına 143,5 bayt (JSON), Parquet zstd sıkıştırma oranı 12,5 (`kanit/olcumler-sude.csv` →
   `olay_basina_bayt_json`, `parquet_zstd_boyut`).
2. **Z11:** yarıda kesme deneyi bir kırılma deneyidir ("toplu iş yazarken kesilirse"). Kanıt `kanit/kesme-deneyi.txt`.
   Çıplak Parquet okunamaz hâle geldi, Delta sağlam kaldı.
3. **Z10:** `rapor/10-kirli-veri.md` kirli veri tablosu ve üç grafiğin bulgu cümleleri. KVKK notu eklenecek. Veride
   kişisel veri yok: sensör kimliği, bölge ve ölçümler.
4. **Birleştirme:** Rapor parçalarındaki tablo numaraları bölüm numarasına göre (Tablo 5.1, 7.3 …). Şekiller grafik
   dosyalarında "Şekil 1–3" yazıyor; son raporda numara değişirse `analiz/toplu_grafik.py` içindeki başlıklar da
   değişmeli.
5. **Gün 5 (tek makinede uçtan uca):** rapordaki toplu sayıların hangi üretimden geleceği en üstteki A.1 maddesinde.

**Kaynakça girdileri** (benim parçalarımda atıf yapılanlar; kaynakçaya bu biçimde girmeli):
- BSM461 Hafta 2 Ders Notu — Tek Makinenin Sınırı: Bellek, Biçim ve Sütunlu Depolama (§7 Parquet Anatomisi, §8 Pushdown, §9 Sıkıştırma Kodekleri ve Bölünebilirlik)
- BSM461 Hafta 3 Ders Notu (§2 idempotentlik, §3 Bölümleme)
- BSM461 Hafta 4 Ders Notu (§5 Küçük Dosya Problemi, §6 Nesne Deposu, §7 Demo: Ölçülen İki Bedel)
- BSM461 Hafta 5 Ders Notu (§3 Shuffle, §4 Combiner, §5 Join Desenleri, §5.2 broadcast join, §6 Veri Çarpıklığı)
- BSM461 Hafta 6 Ders Notu (§4 İş, Aşama, Görev; §5 DataFrame, Catalyst ve explain())
- BSM461 Dönem Projesi Başlangıç Kiti, README.md — https://github.com/sumeyyekaynak/bsm461-proje-kit (§8 bilinçli sadeleştirmeler)

**Bilinen ayrıntılar:**
- Kitte Spark sürücüsü 1 GB. `t4_kirli.py` bu yüzden ham metni belleğe almadan sayıyor ve tekrarları md5 özetiyle
  buluyor. Belleği büyütmek için `spark-defaults.conf`'u değiştirmeye gerek yok.
- Süre ölçümleri saniyenin altında ve tek tük sapan tur var (ör. 1,05 s). Bu yüzden betikler ısınma turu çalıştırıp
  bütün tekil süreleri `not` sütununa yazıyor. Raporda ortalamanın yanında ortanca da var.

## Savunacağım sorular (herkes çalışır)

1. **Neden Parquet, neden zstd?** JSON'dan 12,5 kat küçük, aynı sorgu 3,7 kat hızlı. zstd snappy'den %25,5 küçük ve
   okuma süresi aynı. gzip ile fark ölçülemeyecek kadar küçük (%1,9).
2. **Neden `tarih=` ve neden `repartition`?** Tek gün sorgusu 14,3 kat az bayt okuyor. `repartition` olmadan 28 dosya,
   `bolge=` eklenince 224 küçük dosya oluşuyor ve listeleme 4,8 kat yavaşlıyor.
3. **S3'te yarım kalan iş neden tehlikeli?** Atomik yeniden adlandırma yok. Kesme deneyinde çıplak Parquet boş kaldı.
4. **Delta yarım yazmayı nasıl engelliyor?** Tablo = `_delta_log`'daki son sürümün listesi. Yeni sürüm kaydı yazılmadan
   kimse yeni dosyaları görmez. Kesmeden sonra geçmişte yalnız sürüm 0 vardı.
5. **Planda kaç Exchange var, neden?** Toplu 2'de üç tane: `groupBy(bolge, saat_tr)`, `groupBy(sensor_id)`, `orderBy`.
   İki join de broadcast, shuffle yok. Kısmi toplulaştırma = combiner.
6. **Performans kararın ne?** Ortanca tablosunu `broadcast()` ile işaretlemek. Spark onu kendisi seçmedi. Shuffle 57,5 MB'tan
   7,7 MB'a indi, süre %7,6 (ortanca %10) kısaldı. Kazanç tek makinede küçük, kümede ağ trafiği olarak büyür.
7. **Sıcak nokta var mı?** Sensörlerde yok (en çok ÷ ortanca 1,027). `bolge`'deki 2,14 çakışmadan geliyor. Tuzlama
   kötüleştirdi (2,57), bileşik anahtar düzeltti (1,30).
8. **Tekrarları nasıl buldun, sonucu bozuyor mu?** Bütün alanlara göre 6.036. Üreticinin bildirdiğiyle aynı. 200 sensörün
   sayısını da değiştiriyordu, bu yüzden tekilleştiriyoruz.
9. **Anomali eşiğini nereden buldun?** Titreşim dağılımında 0,5–1,5 arası boş. 1,0 o boşluğun ortası.
10. **TX-200 arızalı mı?** Modelin tamamı değil: 25 sensörden 10'u (181–190). Kalan 15'i öteki modellerle aynı
    (binde 3,06).
