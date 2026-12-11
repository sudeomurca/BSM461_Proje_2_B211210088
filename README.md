# BSM461_Proje_2_B211210088 — IoT sensör telemetrisi ve anomali

BSM 461 Büyük Veriye Giriş dönem projesi · grup kodu `B211210088` · şube 2 · şablon `iot`.
Ortak bağlam ve iş bölümü: [PROJE.md](PROJE.md). Hocanın kit belgesi: [KIT_README.md](KIT_README.md).

> Bu README sıfırdan çalıştırma rehberidir; her üye kendi hattının komutlarını ekler, son hâlini Ayberk
> boş bir klasörde deneyerek doğrular (yönerge Adım 17).

## 1. Gereksinimler

Docker Desktop (Windows'ta WSL 2), Docker'a en az 5 GB bellek, 10 GB boş disk. Windows'ta
`%UserProfile%\.wslconfig` → `[wsl2]` / `memory=5GB`, sonra `wsl --shutdown`.

> **İkinci bir klasörde denemeden önce:** `docker-compose.yml` proje adını (`bsm461`) ve kapsayıcı adlarını sabit
> verir. Depoyu başka bir klasöre klonlayıp denerseniz eski klasörde önce 7. bölümdeki `down -v` komutunu çalıştırın;
> yoksa yeni klasör eski kapsayıcılarla ve eski verilerle çakışır.

## 2. Ortamı kur ve doğrula

```bash
docker compose up -d
docker compose ps                      # kafka ve s3 "healthy"
./dogrula.sh --tam                     # Linux/macOS/Git Bash
# PowerShell:
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```

### Kitten farkımız: `docker-compose.yml`

- **S3 sağlık denetimi** `http://localhost:9333` → `http://127.0.0.1:9333`. Neden: kapsayıcının içinde `localhost`
  önce IPv6'ya (`::1`) çözülüyor, SeaweedFS ise yalnız IPv4'te dinliyor; denetim "Connection refused" ile düşüyor ve
  S3 sağlam çalıştığı hâlde `unhealthy` görünüp Spark ve araçları başlatmıyordu (Windows + Docker 29.1.3'te görüldü,
  2026-12-03). Değişiklik yalnız denetimi etkiler, servisin kendisini değil.

## 3. Senaryo kartı

```bash
docker compose exec araclar sh -c "python araclar/senaryo.py --grup B211210088 --sablon iot > kanit/senaryo.txt"
```
Betik kartı yalnız ekrana yazar; yukarıdaki yönlendirme onu [kanit/senaryo.txt](kanit/senaryo.txt) dosyasına kaydeder
(6. bölümdeki ölçek hesabı bu dosyayı okur).

## 4. Toplu hat

Sıra önemli: her betik bir öncekinin çıktısını okur. Ölçümler `kanit/olcumler-sude.csv`'ye, her betiğin
çıktısı `kanit/t*.txt` dosyalarına kendiliğinden yazılır. Süreler: kitin önerdiği bellekle her biri birkaç dakika.

```bash
# 0) toplu veri: 14 günlük 3 milyon olay + boyut tablosu (s3://ham/iot/tarih=…/, s3://ham/boyut/iot/sensorler.csv)
docker compose exec araclar python araclar/uretici.py --grup B211210088 --sablon iot --toplu 3000000 --gun 14

# 1) Z2 · JSON ↔ Parquet, üç kodek                      → kanit/t1-bicim.txt
docker compose exec spark spark-submit is/t1_bicim.py
# 2) Z4 · S3 dosya düzeni, küçük dosya                  → kanit/t2-duzen.txt
docker compose exec spark spark-submit is/t2_duzen.py
# 3) Z3 · bölüm anahtarı adayları, tuzlama, tekrarlar   → kanit/t3-sicak.txt
docker compose exec spark spark-submit is/t3_sicak.py
# 4) Z10 · kirli veri sayımı ve kararı → s3://islenmis/iot/temiz/ ve karantina/   → kanit/t4-kirli.txt
docker compose exec spark spark-submit is/t4_kirli.py
# 5) Z5 · toplu hat: ham → temizleme (4'teki kararın aynısı) → join → toplulaştırma → Delta, explain, performans
#    (temizleme her çalıştırmada yeniden yapılır; 4 zaten çalıştıysa --temiz-hazir ile atlanabilir)
#    → kanit/toplu-is.txt, explain-1.txt, explain-2.txt, anomali-dagilim.txt, performans-karari.txt
#    Spark UI ekran görüntüsü için iş bitince 5 dk açık kalır: http://localhost:4040 (beklemeden çıkmak için Ctrl+C)
#    (--olc ve --bekle tek komutta: ayrı çalıştırılırsa --olc'suz tur kanit/toplu-is.txt'i performans bölümü
#     olmadan yeniden yazar)
docker compose exec spark spark-submit is/toplu_is.py --sablon iot --olc --bekle 300
#    performans kararının dayanağı: Spark'ın ortanca tablosu için boyut tahmini → kanit/broadcast-tahmini.txt
docker compose exec spark spark-submit is/toplu_is.py --sablon iot --tahmin
# 6) Z7 · Delta: iki sürüm + zaman yolculuğu                                     → kanit/t5-delta.txt
docker compose exec spark spark-submit is/t5_delta.py
#    yarıda kesme deneyi: hazırla → iki yazmayı Ctrl+C ile kes → kontrol          → kanit/t5-kesme-kontrol.txt
docker compose exec spark spark-submit is/t5_delta.py --hazirla
docker compose exec spark spark-submit is/t5_delta.py --yaz delta      # ~5 s sonra Ctrl+C (yazma ~14 s sürer)
docker compose exec spark spark-submit is/t5_delta.py --yaz parquet    # 1–2 s içinde Ctrl+C (yazma ~6 s sürer)
docker compose exec spark spark-submit is/t5_delta.py --kontrol
# 7) Z10 · iki toplu sorunun grafikleri (matplotlib geçici olarak kurulur)        → kanit/grafik-*.png
docker compose run --rm araclar sh -c "pip install -q matplotlib==3.9.2 && python analiz/toplu_grafik.py"
```

Toplu verinin tarihleri üretildiği güne göre değişir (üretici "bugünden geriye" yazar); betikler tarihi
sabit yazmaz, veriden okur.

## 5. Akış hattı

Konu `sensorler`: 3 bölüm, anahtar `sensor_id` (gerekçe: rapor 6.3). Servis deposu MongoDB, `--profile servis` ile açılır.
Git Bash'te `export MSYS_NO_PATHCONV=1` gerekir (yoksa `/opt/kafka/...` yolları bozulur).

```bash
docker compose --profile servis up -d mongo
docker compose exec -u root spark python3 -m pip install -q pymongo==4.10.1   # akış işi Mongo'ya yazsın diye, bir kez

# terminal 1 — üretici, kartın ortalaması
docker compose exec araclar python araclar/uretici.py --grup B211210088 --sablon iot --hiz 200
# terminal 2 — akış işi (Akış 1 eşik + Akış 2 susan/kayıplı), W = 8 dk, tetik 30 s
docker compose exec spark spark-submit is/akis_iot.py --mongo
# terminal 3 — pano, 30 s'de bir kanit/pano.png
docker compose run --rm araclar sh -c "pip install -q matplotlib==3.9.2 && python analiz/pano.py --dongu 30"
```

Akış işi ortanca tablosunu toplu hattın temiz tablosundan okur, yani önce 4. bölüm çalışmış olmalı.
`uyarilar` ilk dakikalarda dolar; `sensor_durum` ise Akış 2 append kipinde ve W = 8 dk olduğu için ancak pencere +
watermark geçince yazılır: üretici ve akış işi **en az ~20 dk** birlikte çalışmalı (sıfırdan denemede 7 dk'da 0,
21 dk'da 200 sensör). Çıktılar
`s3a://tablolar/iot/akis/canli/` ve Mongo `bsm461.uyarilar`, `sensor_durum`, `sensor_durum_gecmis`.

**Ölçümler** (sonuçlar `kanit/` ve `kanit/olcumler-fatih.csv`, rapor 6.3–6.5, 8, 9):

```bash
# a1 — bölüm dengesi, anahtar, geç veri dağılımı (üretici 30 dk çalıştıktan sonra)
docker compose exec araclar python is/a1_kafka.py --konu sensorler
# a2 — üretici acks / idempotent
docker compose exec araclar python is/a2_acks.py
# a3 — watermark: aynı veriyi beş W ile baştan oynat, sonra özetle
for W in 2 5 8 9 10; do
  docker compose exec spark spark-submit is/akis_iot.py --ad a3-w$W --watermark-dk $W     --baslangic earliest --hiz-sinir 6000 --tetik-s 1 --bitince --sorgu 2
done
docker compose exec araclar python is/a3_watermark.py
# a4 — tam bir kez (akış ↔ Kafka'dan toplu yeniden sayım) ve susan/kayıplı doğruluğu
docker compose exec spark spark-submit is/a4_dogruluk.py --ad a3-w8 --tam a3-w10
# a5 — servis p99: Mongo index'siz / index'li, DuckDB
docker compose exec araclar python is/a5_servis.py
# checkpoint yeri karşılaştırması
docker compose exec spark spark-submit is/akis_iot.py --ad ckpt-s3 --ckpt s3 --watermark-dk 2 --sure 480
docker compose exec spark spark-submit is/akis_iot.py --ad ckpt-yerel --watermark-dk 2 --sure 360
```

Kırılma deneylerinin adımları ve saatleri: `kanit/kirilma-akis.txt`.

## 6. Analiz, ölçek, kırılma ve ölçümlerin birleştirilmesi

Ayberk'in betikleri `analiz/` altında, yalnız standart Python kullanır (`araclar` kapsayıcısında çalışır).
Sonuçlar `kanit/` ve `kanit/olcumler-ayberk.csv`'ye (rapor 3, 4, 10.1, 11).

```bash
# Z1 · ölçek hesabı (olcumler-sude.csv, olcumler-fatih.csv ve senaryo.txt'ten)   → kanit/z1-olcek.txt
docker compose exec araclar python analiz/z1_olcek.py
# Z11 · kırılma deneylerinin sayılarını kaynağından olcumler'e kaydet
docker compose exec araclar python analiz/z11_kayit.py
```

**Geç veri oranı deneyi (Z8 Adım 11.4 + Z11 K5).** Önce 4. bölüm (temiz tablo) çalışmış olmalı. İki üretici
**aynı anda**, aynı süre (20 dk), iki ayrı konuya yazar; çıktıları kanıt olarak kaydedilir:

```bash
# terminal 1 — kartın geç oranı (%5)
docker compose exec araclar sh -c "python araclar/uretici.py --grup B211210088 --sablon iot --hiz 200 --sure 1200 --konu sensorler-gec05 > kanit/kirilma-deneyi-gec05-uretici.txt 2>&1"
# terminal 2 — geç oranı %30
docker compose exec araclar sh -c "python araclar/uretici.py --grup B211210088 --sablon iot --hiz 200 --sure 1200 --konu sensorler-gec30 --gec-orani 0.3 > kanit/kirilma-deneyi-gec30-uretici.txt 2>&1"
# ikisi bitince, sırayla (tek Spark işi): aynı W = 8 dk ile baştan oynatma; %30'u W = 10 dk ile de
docker compose exec spark spark-submit is/akis_iot.py --konu sensorler-gec05 --ad gec05-w8  --watermark-dk 8  --baslangic earliest --hiz-sinir 6000 --tetik-s 1 --bitince --sorgu 2
docker compose exec spark spark-submit is/akis_iot.py --konu sensorler-gec30 --ad gec30-w8  --watermark-dk 8  --baslangic earliest --hiz-sinir 6000 --tetik-s 1 --bitince --sorgu 2
docker compose exec spark spark-submit is/akis_iot.py --konu sensorler-gec30 --ad gec30-w10 --watermark-dk 10 --baslangic earliest --hiz-sinir 6000 --tetik-s 1 --bitince --sorgu 2
# özet                                                                    → kanit/kirilma-deneyi-gec-orani.txt
docker compose exec araclar python analiz/z11_gec_veri.py
# veri sözlüğü için örnek olaylar (rapor Ek B)                             → kanit/veri-ornek.txt
docker compose exec araclar python analiz/veri_ornek.py --konu sensorler-gec05 --n 5
```

**Bütün ölçümler tek dosyada** (yönerge: `kanit/olcumler.csv`). Herkesin ölçümü bittikten sonra en son:

```bash
docker compose exec araclar python analiz/olcumler_birlestir.py     # kanit/olcumler-*.csv → kanit/olcumler.csv
```

## 7. Kapatma

```bash
docker compose stop
docker compose --profile arama --profile pano --profile servis down -v   # BÜTÜN veriyi siler
```
