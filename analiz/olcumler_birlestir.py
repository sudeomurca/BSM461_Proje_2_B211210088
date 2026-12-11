# -*- coding: utf-8 -*-
"""Bütün ölçümleri yönergedeki tek dosyada birleştirir: kanit/olcumler-*.csv → kanit/olcumler.csv

    docker compose exec araclar python analiz/olcumler_birlestir.py

Kaynak dosyalara dokunmaz. Sıra: Sude, Fatih, Ayberk (her dosyanın kendi sırası korunur). Aynı (kisi, bilesen, ne)
iki kez görünürse sonuncusu kalır. Sonunda bileşen başına satır sayısını yazar (Adım 16.5: rapordaki her sayı
bu dosyada olmalı).
"""
import csv, glob, os
from collections import Counter

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KANIT = os.path.join(KOK, "kanit")
ALANLAR = ["tarih", "kisi", "bilesen", "ne", "deger", "birim", "tekrar", "komut", "not"]
SIRA = ["sude", "fatih", "ayberk"]

dosyalar = sorted(glob.glob(os.path.join(KANIT, "olcumler-*.csv")),
                  key=lambda y: (SIRA.index(k) if (k := os.path.basename(y)[9:-4]) in SIRA else 99, y))
satirlar = {}
for yol in dosyalar:
    with open(yol, encoding="utf-8-sig", newline="") as f:
        for s in csv.DictReader(f):
            s = {k: (s.get(k) or "") for k in ALANLAR}
            satirlar[(s["kisi"], s["bilesen"], s["ne"])] = s

hedef = os.path.join(KANIT, "olcumler.csv")
with open(hedef, "w", encoding="utf-8", newline="") as f:
    w = csv.DictWriter(f, fieldnames=ALANLAR)
    w.writeheader()
    w.writerows(satirlar.values())

print(f"→ kanit/olcumler.csv · {len(satirlar)} satır · kaynaklar: "
      + ", ".join(os.path.basename(y) for y in dosyalar))
for (kisi, bil), n in sorted(Counter((s["kisi"], s["bilesen"]) for s in satirlar.values()).items()):
    print(f"   {kisi:<7} {bil:<4} {n:>4}")
