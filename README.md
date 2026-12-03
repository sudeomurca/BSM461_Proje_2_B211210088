# BSM461_Proje_2_B211210088 — IoT sensör telemetrisi ve anomali

BSM 461 Büyük Veriye Giriş dönem projesi · grup kodu `B211210088` · şube 2 · şablon `iot`.
Ortak bağlam ve iş bölümü: [PROJE.md](PROJE.md). Hocanın kit belgesi: [KIT_README.md](KIT_README.md).

> Bu README sıfırdan çalıştırma rehberidir; her üye kendi hattının komutlarını ekler, son hâlini Ayberk
> boş bir klasörde deneyerek doğrular (yönerge Adım 17).

## 1. Gereksinimler

Docker Desktop (Windows'ta WSL 2), Docker'a en az 5 GB bellek, 10 GB boş disk. Windows'ta
`%UserProfile%\.wslconfig` → `[wsl2]` / `memory=5GB`, sonra `wsl --shutdown`.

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
docker compose exec araclar python araclar/senaryo.py --grup B211210088 --sablon iot
```
Çıktı: [kanit/senaryo.txt](kanit/senaryo.txt)

## 4. Toplu hat

```bash
docker compose exec araclar python araclar/uretici.py --grup B211210088 --sablon iot --toplu 3000000 --gun 14
docker compose exec spark spark-submit is/toplu_is.py --sablon iot
```
<!-- Sude: kendi işlerinin komutlarını buraya ekle -->

## 5. Akış hattı

```bash
# terminal 1
docker compose exec araclar python araclar/uretici.py --grup B211210088 --sablon iot --hiz 50
# terminal 2
docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot
```
<!-- Fatih: konu tasarımı, akis_iot.py, servis deposu ve pano komutları buraya -->

## 6. Analiz ve grafikler

<!-- Ayberk: analiz/ betikleri buraya -->

## 7. Kapatma

```bash
docker compose stop
docker compose --profile arama --profile pano --profile servis down -v   # BÜTÜN veriyi siler
```
