# -*- coding: utf-8 -*-
"""Rapor parçalarını yönerge Bölüm 6'daki sırayla tek Markdown dosyasında birleştirir.

    python analiz/rapor_birlestir.py            → rapor/BSM461_Proje_2_B211210088.md

Sıra: 01 kapak · 02 özet · 03 mimari · 04 ölçek · 05 depolama · 06 bölümleme · 07 toplu · 08 akış ·
09 servis/pano · 10 (10-kvkk → 10-kirli-veri) · 11 kırılma · 12 YZ beyanı · 13 katkı · 14 kaynakça + ekler.
Parça dosyalarına dokunmaz. 10. bölümde Sude'nin "10.x / 10.y" başlıkları 10.2 / 10.3 olur ve toplu grafikler
(Şekil 1–3) metne gömülür. PDF için: pandoc ile HTML'e (rapor klasöründe: pandoc BSM461_Proje_2_B211210088.md -s -c pdf-stil.css
-o rapor.html), sonra tarayıcıdan "PDF olarak yazdır" (A4, üstbilgi/altbilgi kapalı; 11 punto, 24 sayfa).
"""
import os, re

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAPOR = os.path.join(KOK, "rapor")
SIRA = ["01-kapak.md", "02-ozet.md", "03-mimari.md", "04-olcek.md", "05-depolama.md", "06-bolumleme-toplu.md",
        "07-toplu-hat.md", "08-akis.md", "09-servis-pano.md", "10-kvkk.md", "10-kirli-veri.md", "11-kirilma.md",
        "12-yz-beyani.md", "13-katki.md", "14-ekler-kaynakca.md"]
GRAFIK = {
    "- **Şekil 1**": "![Şekil 1](../kanit/grafik-toplu1-bolge-saat.png)\n\n",
    "- **Şekil 2**": "![Şekil 2](../kanit/grafik-toplu2-model.png)\n\n",
    "- **Şekil 3**": "![Şekil 3](../kanit/grafik-toplu2-kayip.png)\n\n",
}


def oku(ad):
    return open(os.path.join(RAPOR, ad), encoding="utf-8-sig").read().strip()


parcalar = []
for ad in SIRA:
    yol = os.path.join(RAPOR, ad)
    if not os.path.exists(yol):
        parcalar.append(f"> [EKSİK PARÇA: rapor/{ad}]")
        continue
    m = oku(ad)
    if ad == "10-kvkk.md":
        m = re.sub(r"\n> Birleştirmede 10\. bölüm.*?\n\n", "\n\n", m, flags=re.S)
        m = m.replace("# 10. Veri kalitesi ve bulgular (Z10) — 10.1 KVKK notu ve bölümün düzeni",
                      "# 10. Veri kalitesi ve bulgular (Z10)")
    if ad == "10-kirli-veri.md":
        m = re.sub(r"^# .*?\n", "", m, count=1)                       # ilk başlık: 10. bölüm zaten açıldı
        m = re.sub(r"^> .*?\n(> .*?\n)*", "", m.lstrip(), flags=re.M, count=1)
        m = m.replace("## 10.x ", "## 10.2 ").replace("## 10.y Toplu sorulara iki (üç) grafik",
                                                      "## 10.3 Toplu sorulara grafikler")
        for anahtar, resim in GRAFIK.items():
            m = m.replace(anahtar, resim + anahtar)
    parcalar.append(m)

metin = "\n\n<div style=\"page-break-after: always\"></div>\n\n".join(parcalar[:1]) + "\n\n<div style=\"page-break-after: always\"></div>\n\n" + "\n\n".join(parcalar[1:]) + "\n"
hedef = os.path.join(RAPOR, "BSM461_Proje_2_B211210088.md")
with open(hedef, "w", encoding="utf-8") as f:
    f.write(metin)
eksik = len(re.findall(r"\[(DOLDURULACAK|ÖLÇÜLECEK|H01 GEREKLİ|EKSİK PARÇA|İMZA|SOYAD[^\]]*)", metin))
print(f"→ rapor/BSM461_Proje_2_B211210088.md · {len(metin):,} karakter · doldurulacak yer: {eksik}")
