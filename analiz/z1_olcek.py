# -*- coding: utf-8 -*-
"""Z1 · ölçek ve eşik kararı — zarf arkası hesap (rapor 4. bölüm).

    docker compose exec araclar python analiz/z1_olcek.py

Girdiler ÖLÇÜLMÜŞ sayılardır; bu betik yalnız çarpar ve böler:
  - olay başına bayt (JSON), ham JSON ve Parquet zstd boyutu → kanit/olcumler-sude.csv (is/t1_bicim.py)
  - üreticinin acks=all + idempotent gönderim hızı          → kanit/olcumler-fatih.csv (is/a2_acks.py)
  - ortalama hız, tepe çarpanı, saklama süresi                → kanit/senaryo.txt (senaryo kartı)
  - Kafka'nın saklama süresi (log.retention.hours = 168)      → kitin varsayılanı (H10 sunumu, "Saklama süresi")
Çıktı: kanit/z1-olcek.txt ve kanit/olcumler-ayberk.csv (bu satırların "not"u "hesap:" ile başlar).
"""
import os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_ayberk import KANIT, olcumleri_oku, olcum, tr, kanit_yaz

KOMUT = "python analiz/z1_olcek.py"
GB = 1e9

# ── senaryo kartı (kanit/senaryo.txt) ──────────────────────────────────────────────────────────────────
kart = open(os.path.join(KANIT, "senaryo.txt"), encoding="utf-8").read()
HIZ = int(re.search(r"saniyede (\d+) ölçüm", kart).group(1))                 # 200
TEPE = int(re.search(r"ortalamanın (\d+) katı", kart).group(1))              # 2
SAKLAMA = int(re.search(r"ham veri (\d+) gün", kart).group(1))               # 365
KAFKA_SAKLAMA_GUN = 168 / 24                                                  # kit varsayılanı, H10

# ── ölçülmüş girdiler ──────────────────────────────────────────────────────────────────────────────────
sude, fatih = olcumleri_oku("sude"), olcumleri_oku("fatih")
BAYT = float(sude[("Z1", "olay_basina_bayt_json")]["deger"])                 # 143,543 bayt/olay
JSON_B = float(sude[("Z2", "ham_json_boyut")]["deger"])
ZSTD_B = float(sude[("Z2", "parquet_zstd_boyut")]["deger"])
ORAN = JSON_B / ZSTD_B                                                        # ≈ 12,48
URETICI = float(fatih[("Z8", "uretici_acksall_idem_hiz")]["deger"])          # mesaj/s, tek üretici, tek kopya

s = [f"Z1 · ölçek hesabı · senaryo kartı: {HIZ} olay/s ortalama, tepe {TEPE}×, saklama {SAKLAMA} gün",
     f"ölçülmüş girdiler: olay başına {tr(BAYT, '.1f')} bayt (JSON) · Parquet zstd sıkıştırma {tr(ORAN, '.2f')} kat "
     f"({tr(JSON_B)} ÷ {tr(ZSTD_B)} bayt) · tek üretici acks=all+idempotent {tr(URETICI)} mesaj/s",
     "birimler: GB = 10^9 bayt, TB = 10^12 bayt · bütün satırlar HESAP (ölçüm değil)\n"]

baslik = (f"{'ölçek':>6}{'ort. olay/s':>13}{'tepe olay/s':>13}{'tepe giriş':>13}{'olay/gün':>16}"
          f"{'JSON/gün':>11}{'JSON/365 gün':>15}{'Parquet/365 gün':>17}{'Kafka 7 gün':>13}{'tepe ÷ üretici':>16}")
s.append(baslik)
for kat in (1, 10, 100):
    hiz = HIZ * kat
    tepe = hiz * TEPE
    gun_olay = hiz * 86_400
    gun_b = gun_olay * BAYT
    yil_b = gun_b * SAKLAMA
    pq_b = yil_b / ORAN
    kafka_b = gun_b * KAFKA_SAKLAMA_GUN
    tepe_kbs = tepe * BAYT / 1e3
    pay = tepe / URETICI
    s.append(f"{str(kat) + '×':>6}{tr(hiz):>13}{tr(tepe):>13}{tr(tepe_kbs, ',.1f') + ' KB/s':>13}{tr(gun_olay):>16}"
             f"{tr(gun_b / GB, ',.2f') + ' GB':>11}{tr(yil_b / 1e12, '.2f') + ' TB':>15}"
             f"{tr(pq_b / GB, ',.1f') + ' GB':>17}{tr(kafka_b / GB, ',.1f') + ' GB':>13}{tr(100 * pay, '.1f') + ' %':>16}")
    on = f"x{kat}"
    olcum("Z1", f"{on}_ort_hiz", hiz, "olay/s", KOMUT, f"hesap: kart {HIZ} olay/s × {kat}")
    olcum("Z1", f"{on}_tepe_hiz", tepe, "olay/s", KOMUT, f"hesap: ortalama × {TEPE} (kart)")
    olcum("Z1", f"{on}_tepe_giris", tepe * BAYT, "bayt/s", KOMUT, "hesap: tepe olay/s × olay başına bayt")
    olcum("Z1", f"{on}_gunluk_olay", gun_olay, "olay/gün", KOMUT, "hesap: ort. olay/s × 86.400")
    olcum("Z1", f"{on}_gunluk_json", gun_b, "bayt/gün", KOMUT, "hesap: olay/gün × olay başına bayt")
    olcum("Z1", f"{on}_saklanan_json", yil_b, "bayt", KOMUT, f"hesap: bayt/gün × {SAKLAMA} gün (kart)")
    olcum("Z1", f"{on}_saklanan_parquet_zstd", pq_b, "bayt", KOMUT, f"hesap: JSON ÷ {ORAN:.4f} (t1_bicim oranı)")
    olcum("Z1", f"{on}_kafka_7gun", kafka_b, "bayt", KOMUT, "hesap: bayt/gün × 7 (log.retention.hours=168, kit)")
    olcum("Z1", f"{on}_tepe_bolu_uretici", 100 * pay, "%", KOMUT,
          "hesap: tepe olay/s ÷ ölçülen tek üretici hızı (a2, acks=all+idempotent)")
olcum("Z1", "parquet_zstd_orani", ORAN, "kat", KOMUT, "hesap: ham_json_boyut ÷ parquet_zstd_boyut (olcumler-sude)")

s.append("\nOkuma: 'tepe ÷ üretici' = kartın tepe yükü, kitte ölçülen tek bir üreticinin hızının yüzde kaçı.")
metin = "\n".join(s)
print(metin)
print("→ " + kanit_yaz("z1-olcek.txt", metin))
