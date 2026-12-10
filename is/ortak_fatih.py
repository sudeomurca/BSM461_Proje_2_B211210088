# -*- coding: utf-8 -*-
"""Akış/servis betiklerinin ortak yardımcıları (pyspark gerektirmez; araclar kapsayıcısında da çalışır)."""
import csv, datetime, os

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KANIT = os.path.join(KOK, "kanit")
OLCUM_CSV = os.path.join(KANIT, "olcumler-fatih.csv")
ALANLAR = ["tarih", "kisi", "bilesen", "ne", "deger", "birim", "tekrar", "komut", "not"]


def olcum(bilesen, ne, deger, birim, komut, not_="", tekrar=1):
    """kanit/olcumler-fatih.csv: aynı (bilesen, ne) yeniden ölçülünce eski satırın yerine geçer."""
    os.makedirs(KANIT, exist_ok=True)
    satirlar = []
    if os.path.exists(OLCUM_CSV):
        with open(OLCUM_CSV, encoding="utf-8-sig", newline="") as f:
            satirlar = [s for s in csv.DictReader(f) if not (s["bilesen"] == bilesen and s["ne"] == ne)]
    if isinstance(deger, float):
        deger = f"{deger:.4f}".rstrip("0").rstrip(".")
    satirlar.append(dict(zip(ALANLAR, [datetime.date.today().isoformat(), "Fatih", bilesen, ne, deger, birim,
                                       tekrar, komut, not_])))
    with open(OLCUM_CSV + ".gecici", "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=ALANLAR)
        w.writeheader()
        w.writerows(satirlar)
    os.replace(OLCUM_CSV + ".gecici", OLCUM_CSV)


def tr(x, f=",.0f"):
    return format(x, f).replace(",", "#").replace(".", ",").replace("#", ".")


def kanit_yaz(ad, metin):
    os.makedirs(KANIT, exist_ok=True)
    with open(os.path.join(KANIT, ad), "w", encoding="utf-8") as f:
        f.write(metin.rstrip() + "\n")
    return "kanit/" + ad
