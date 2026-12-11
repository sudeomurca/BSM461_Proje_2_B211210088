# -*- coding: utf-8 -*-
"""Z11 · kırılma deneylerinin sayılarını kanit/olcumler-ayberk.csv'ye kaydeder (rapor 11. bölüm).

    docker compose exec araclar python analiz/z11_kayit.py

Yeni ölçüm yapmaz. Fatih'in ve Sude'nin deneylerinde kanıt dosyasında duran ama olcumler-*.csv'ye girmemiş sayıları
kaynağından okur ve "kisi" sütununda ölçümü yapan kişiyle kaydeder (Adım 16.5: rapordaki her sayı olcumler.csv'de):
  - Spark'ın ilerleme kayıtları (analiz/veri/akis/<ad>-<sorgu>.json): yığın süresi ortanca / en çok
  - kanit/kirilma-akis.txt: 3. çalıştırmanın (tepe yük, birikmiş veri) yığın süresi ve Kafka kesintisi sayıları
  - kanit/t5-kesme-kontrol.txt: yarıda kesme deneyinin satır sayıları
"""
import json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_ayberk import KOK, KANIT, olcum

KOMUT = "python analiz/z11_kayit.py"
AKIS = os.path.join(KOK, "analiz", "veri", "akis")


def sayi(m):
    return float(m.replace(".", "").replace(",", "."))


# 1) Spark ilerleme kayıtları: yığın süresi (yalnız girdisi olan yığınlar; akis_iot.py'nin özetiyle aynı kural)
for ad in ("kirilma", "ckpt-s3", "ckpt-yerel"):
    for sorgu in ("akis1_esik", "akis2_susan"):
        yol = os.path.join(AKIS, f"{ad}-{sorgu}.json")
        if not os.path.exists(yol):
            continue
        ps = json.load(open(yol, encoding="utf-8"))
        sureler = sorted(p["durationMs"].get("triggerExecution", 0) for p in ps if p["numInputRows"])
        if not sureler:
            continue
        on = f"{ad.replace('-', '_')}_{sorgu}"
        kaynak = f"analiz/veri/akis/{ad}-{sorgu}.json (StreamingQueryProgress.durationMs.triggerExecution)"
        olcum("Z11", f"{on}_yigin_ortanca", sureler[len(sureler) // 2] / 1000, "s", KOMUT, kaynak, kisi="Fatih")
        olcum("Z11", f"{on}_yigin_en_cok", sureler[-1] / 1000, "s", KOMUT, kaynak, kisi="Fatih")

# 2) kanit/kirilma-akis.txt (2026-12-06, Fatih): tepe yük 3. çalıştırma ve Kafka kesintisi
metin = open(os.path.join(KANIT, "kirilma-akis.txt"), encoding="utf-8").read()
m = re.search(r"Tepe yük\s*:.*?ortanca ([\d,]+) s, en çok ([\d,]+) s", metin, re.S)
if m:
    k = "kanit/kirilma-akis.txt · 400 olay/s, 3. çalıştırma (kesintilerden sonra birikmiş veri)"
    olcum("Z11", "tepe_akis1_yigin_ortanca", sayi(m.group(1)), "s", KOMUT, k, kisi="Fatih")
    olcum("Z11", "tepe_akis1_yigin_en_cok", sayi(m.group(2)), "s", KOMUT, k, kisi="Fatih")
m = re.search(r"K2 sonucu:.*?akis1 yığın süresi ortanca ([\d,]+) s · en çok ([\d,]+) s", metin)
if m:
    k = "kanit/kirilma-akis.txt · 400 olay/s, 2. çalıştırma (Mongo durmadan önce)"
    olcum("Z11", "tepe2_akis1_yigin_ortanca", sayi(m.group(1)), "s", KOMUT, k, kisi="Fatih")
    olcum("Z11", "tepe2_akis1_yigin_en_cok", sayi(m.group(2)), "s", KOMUT, k, kisi="Fatih")
m = re.search(r"K2 sonucu:.*?akis2 ortanca ([\d,]+) s · en çok ([\d,]+) s", metin)
if m:
    k = "kanit/kirilma-akis.txt · 400 olay/s, 2. çalıştırma (Mongo durmadan önce)"
    olcum("Z11", "tepe2_akis2_yigin_ortanca", sayi(m.group(1)), "s", KOMUT, k, kisi="Fatih")
    olcum("Z11", "tepe2_akis2_yigin_en_cok", sayi(m.group(2)), "s", KOMUT, k, kisi="Fatih")
m = re.search(r"durumlu operatörler yığın başına ([\d,]+)–([\d,]+) s", metin)
if m:
    k = "kanit/kirilma-akis.txt · 200 olay/s, 4. çalıştırma"
    olcum("Z11", "durumlu_operator_sure_en_az", sayi(m.group(1)), "s", KOMUT, k, kisi="Fatih")
    olcum("Z11", "durumlu_operator_sure_en_cok", sayi(m.group(2)), "s", KOMUT, k, kisi="Fatih")
m = re.search(r"uyarilar tablosu ([\d.]+) nesne", metin)
if m:
    olcum("Z11", "uyarilar_delta_nesne", sayi(m.group(1)), "nesne", KOMUT, "kanit/kirilma-akis.txt · 4. çalıştırma sonu",
          kisi="Fatih")
m = re.search(r"konuda ([\d.]+) mesaj − ([\d.]+) bire bir tekrar = ([\d.]+) tekil = üreticinin gönderdiği ([\d.]+) \+ ([\d.]+)",
              metin)
if m:
    k = "kanit/kirilma-akis.txt, kanit/a1-kafka-kirilma.txt · Kafka ≈ 60 s durduruldu"
    olcum("Z11", "kafka_kesinti_konu_mesaj", sayi(m.group(1)), "mesaj", KOMUT, k, kisi="Fatih")
    olcum("Z11", "kafka_kesinti_tekil_mesaj", sayi(m.group(3)), "mesaj", KOMUT, k, kisi="Fatih")
    olcum("Z11", "kafka_kesinti_uretici_gonderilen", sayi(m.group(4)) + sayi(m.group(5)), "olay", KOMUT,
          k + " · iki üretici çalıştırmasının toplamı", kisi="Fatih")
    olcum("Z11", "kafka_kesinti_kayip", sayi(m.group(4)) + sayi(m.group(5)) - sayi(m.group(3)), "olay", KOMUT,
          k + " · gönderilen − tekil", kisi="Fatih")
m = re.search(r"akış ([\d.]+) olay ↔ Kafka'dan toplu yeniden sayım ([\d.]+) olay",
              open(os.path.join(KANIT, "a4-dogruluk-sensorler-kirilma.txt"), encoding="utf-8").read())
if m:
    k = "kanit/a4-dogruluk-sensorler-kirilma.txt · üç kesintiden sonra"
    olcum("Z11", "kirilma_akis_olay", sayi(m.group(1)), "olay", KOMUT, k, kisi="Fatih")
    olcum("Z11", "kirilma_toplu_yeniden_sayim_olay", sayi(m.group(2)), "olay", KOMUT, k, kisi="Fatih")

# 3) yarıda kesme deneyi (Sude, 2026-12-05)
kesme = open(os.path.join(KANIT, "t5-kesme-kontrol.txt"), encoding="utf-8").read()
for hedef in ("delta", "parquet"):
    m = re.search(rf"^{hedef}\s+([\d.]+)\s+([\d.]+)", kesme, re.M)
    if m:
        olcum("Z11", f"kesme_{hedef}_once", sayi(m.group(1)), "satır", KOMUT, "kanit/t5-kesme-kontrol.txt", kisi="Sude")
        olcum("Z11", f"kesme_{hedef}_sonra", sayi(m.group(2)), "satır", KOMUT, "kanit/t5-kesme-kontrol.txt", kisi="Sude")

print("→ kanit/olcumler-ayberk.csv (Z11 satırları)")
