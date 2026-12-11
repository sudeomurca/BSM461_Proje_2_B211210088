# -*- coding: utf-8 -*-
"""Ayberk'in betiklerinin ortak yardımcıları (yalnız standart kütüphane; araclar kapsayıcısında da, bilgisayarda da çalışır).

Ölçümler kanit/olcumler-ayberk.csv'ye PROJE.md'deki biçimde yazılır:
    tarih,kisi,bilesen,ne,deger,birim,tekrar,komut,not
Aynı (bilesen, ne) yeniden yazılınca eski satırın yerine geçer (Sude'nin ve Fatih'in betikleriyle aynı kural).
Hesaplanan (ölçülmemiş) sayıların "not" sütunu "hesap:" ile başlar.
"""
import csv, datetime, os

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KANIT = os.path.join(KOK, "kanit")
OLCUM_CSV = os.path.join(KANIT, "olcumler-ayberk.csv")
ALANLAR = ["tarih", "kisi", "bilesen", "ne", "deger", "birim", "tekrar", "komut", "not"]


def olcumleri_oku(ad):
    """kanit/olcumler-<ad>.csv → {(bilesen, ne): satır}"""
    yol = os.path.join(KANIT, f"olcumler-{ad}.csv")
    with open(yol, encoding="utf-8-sig", newline="") as f:
        return {(s["bilesen"], s["ne"]): s for s in csv.DictReader(f)}


def olcum(bilesen, ne, deger, birim, komut, not_="", tekrar=1, kisi="Ayberk"):
    os.makedirs(KANIT, exist_ok=True)
    satirlar = []
    if os.path.exists(OLCUM_CSV):
        with open(OLCUM_CSV, encoding="utf-8-sig", newline="") as f:
            satirlar = [s for s in csv.DictReader(f) if not (s["bilesen"] == bilesen and s["ne"] == ne)]  # kisi farketmez
    if isinstance(deger, float):
        deger = f"{deger:.4f}".rstrip("0").rstrip(".")
    satirlar.append(dict(zip(ALANLAR, [datetime.date.today().isoformat(), kisi, bilesen, ne, deger, birim,
                                       tekrar, komut, not_])))
    with open(OLCUM_CSV + ".gecici", "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=ALANLAR)
        w.writeheader()
        w.writerows(satirlar)
    os.replace(OLCUM_CSV + ".gecici", OLCUM_CSV)


def tr(x, f=",.0f"):
    """Türkçe sayı yazımı: 1.234.567,89"""
    return format(x, f).replace(",", "#").replace(".", ",").replace("#", ".")


def kanit_yaz(ad, metin):
    os.makedirs(KANIT, exist_ok=True)
    with open(os.path.join(KANIT, ad), "w", encoding="utf-8") as f:
        f.write(metin.rstrip() + "\n")
    return "kanit/" + ad
