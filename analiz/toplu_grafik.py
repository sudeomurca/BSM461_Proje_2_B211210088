# -*- coding: utf-8 -*-
"""Z10 · iki toplu sorunun grafikleri — toplu_is.py'nin küçük sonuç tablolarından (analiz/veri/*.csv).

    docker compose run --rm araclar sh -c "pip install -q matplotlib==3.9.2 && python analiz/toplu_grafik.py"

(araclar imajında pandas var, matplotlib yok; bilgisayarınıza bir şey kurmanız gerekmez.)
Çıktılar:
  kanit/grafik-toplu1-bolge-saat.png   Toplu 1 · bölge × Türkiye saati ortalama sıcaklık
  kanit/grafik-toplu2-model.png        Toplu 2 · model bazında anomali sıklığı (binde)
  kanit/grafik-toplu2-kayip.png        Toplu 2 · sensör başına veri kaybı oranı (sıralı)
Her grafiğin bulgu cümlesi rapor/07-toplu-hat.md'de; cümledeki sayılar kanit/toplu-is.txt'den gelir.
"""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VERI = os.path.join(KOK, "analiz", "veri")
KANIT = os.path.join(KOK, "kanit")
plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.alpha": 0.3})

# ── Toplu 1 ────────────────────────────────────────────────────────────────────
t1 = pd.read_csv(os.path.join(VERI, "toplu1_bolge_saat.csv"))
sira = t1.groupby("bolge")["ort_sicaklik"].mean().sort_values(ascending=False).index
fig, ax = plt.subplots(figsize=(10, 6.2))
for bolge in sira:
    d = t1[t1["bolge"] == bolge].sort_values("saat_tr")
    ax.plot(d["saat_tr"], d["ort_sicaklik"], marker="o", markersize=3, linewidth=1.8, label=bolge)
ax.set_xticks(range(0, 24, 2))
ax.set_xlabel("Günün saati (Türkiye saati, UTC+3)")
ax.set_ylabel("Ortalama sıcaklık (°C)")
ax.set_title("Şekil 1 · Bölgeye ve günün saatine göre ortalama sıcaklık (anomali olmayan ölçümler)")
ax.legend(title="Bölge (ortalama sıcaklığa göre sıralı)", ncol=7, fontsize=9, loc="upper center",
          bbox_to_anchor=(0.5, -0.13), frameon=False)
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-toplu1-bolge-saat.png"), dpi=150)
plt.close(fig)

# ── Toplu 2 · model ────────────────────────────────────────────────────────────
m = pd.read_csv(os.path.join(VERI, "toplu2_model.csv")).sort_values("anomali_binde", ascending=False)
fig, ax = plt.subplots(figsize=(8, 4.5))
cubuk = ax.bar(m["model"], m["anomali_binde"], color="#4C72B0")
for c, (_, r) in zip(cubuk, m.iterrows()):
    ax.annotate(f"{r['anomali_binde']:.2f}‰\n({int(r['sensor'])} sensör)".replace(".", ","),
                (c.get_x() + c.get_width() / 2, c.get_height()), ha="center", va="bottom", fontsize=9)
ax.set_xlabel("Sensör modeli (sensorler.csv)")
ax.set_ylabel("Anomali sıklığı (binde, ölçüm başına)")
ax.set_title("Şekil 2 · Model bazında anomali sıklığı")
ax.set_ylim(0, m["anomali_binde"].max() * 1.25)
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-toplu2-model.png"), dpi=150)
plt.close(fig)

# ── Toplu 2 · sensör başına veri kaybı ────────────────────────────────────────
s = pd.read_csv(os.path.join(VERI, "toplu2_sensor.csv")).sort_values("kayip_orani", ascending=False).reset_index(drop=True)
fig, ax = plt.subplots(figsize=(10, 4.5))
ax.bar(s.index, s["kayip_orani"] * 100, width=1.0, color="#DD8452")
ax.set_xlabel(f"Sensörler (kayıp oranına göre sıralı, {len(s)} sensör)")
ax.set_ylabel("Veri kaybı oranı (%)")
ax.set_title("Şekil 3 · Sensör başına veri kaybı oranı (beklenen = ortanca ölçüm sayısı)")
ax.set_xlim(-1, len(s))
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-toplu2-kayip.png"), dpi=150)
plt.close(fig)

print("→ kanit/grafik-toplu1-bolge-saat.png · kanit/grafik-toplu2-model.png · kanit/grafik-toplu2-kayip.png")
