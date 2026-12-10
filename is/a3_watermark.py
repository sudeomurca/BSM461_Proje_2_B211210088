# -*- coding: utf-8 -*-
"""Z8 · watermark deneyinin özeti — a3 yeniden oynatmalarından sonra (araclar ya da spark kapsayıcısında):

    for w in 2 5 8 9 10; do docker compose exec spark spark-submit is/akis_iot.py --ad a3-w$w --watermark-dk $w \
        --baslangic earliest --hiz-sinir 6000 --tetik-s 1 --bitince --sorgu 2; done
    docker compose exec araclar python is/a3_watermark.py

Kafka'daki aynı 30 dk'lık veri (senaryo hızı, 200 olay/s) her W için baştan oynatılır. maxOffsetsPerTrigger = 6000
(≈ 30 s'lik veri) ile her yığın gerçek zamandaki bir tetiğe karşılık gelir, böylece watermark gerçek akıştaki gibi
ilerler. Atılan satır: Spark'ın numRowsDroppedByWatermark sayacı (ilk durumlu operatör = tekilleştirme).
Susan sensör sonucunun gecikmesi = pencere (5 dk) + W (hesap; pencere ancak watermark geçince kesinleşir).
"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_fatih import KOK, olcum, tr, kanit_yaz

KOMUT = "python is/a3_watermark.py"
KAYIP_SINIRI, UYARI_S = 1.0, 600                                  # senaryo kartı: %1, 600 s
s = ["Kafka 'sensorler' · 30 dk · ≈ 200 olay/s · her W için aynı veri baştan (yığın başına 6000 ofset ≈ 30 s)",
     f"\n{'W (dk)':>7}{'girdi':>10}{'atılan':>9}{'atılan %':>10}{'durum satırı':>14}{'susan sonucu (s)':>18}"
     f"{'kayıp ≤ %1':>12}{'≤ 600 s':>9}"]
for w in (2, 5, 8, 9, 10):
    yol = os.path.join(KOK, "analiz", "veri", "akis", f"a3-w{w}-akis2_susan.json")
    if not os.path.exists(yol):
        continue
    ps = json.load(open(yol, encoding="utf-8"))
    girdi = sum(p["numInputRows"] for p in ps)
    atilan = sum(op.get("numRowsDroppedByWatermark", 0) for p in ps for op in p.get("stateOperators", []))
    durum = max(sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators", [])) for p in ps)
    oran = 100 * atilan / girdi
    gecikme = 300 + w * 60
    s.append(f"{w:>7}{tr(girdi):>10}{tr(atilan):>9}{tr(oran, '.2f'):>10}{tr(durum):>14}{gecikme:>18}"
             f"{'✓' if oran <= KAYIP_SINIRI else '✗':>12}{'✓' if gecikme <= UYARI_S else '✗':>9}")
    olcum("Z8", f"watermark_{w}dk_atilan_yuzde", oran, "%", KOMUT, f"{atilan}/{girdi} satır · numRowsDroppedByWatermark")
    olcum("Z8", f"watermark_{w}dk_durum_satiri", durum, "satır", KOMUT, "bütün durumlu operatörlerin en çok satırı")
s.append("\nAkış 1 (eşik, update modu) W'den bağımsız: uyarı her tetikte (30 s) çıkar; W yalnız geç olayın sayılıp "
         "sayılmayacağını ve durumun ne kadar tutulacağını belirler.")
metin = "\n".join(s)
print(metin)
print("→ " + kanit_yaz("a3-watermark.txt", metin))
