# -*- coding: utf-8 -*-
"""Z9 · canlı pano — servis deposundan (MongoDB) okur, PNG'yi yeniler. araclar kapsayıcısında:

    docker compose run --rm araclar sh -c "pip install -q matplotlib==3.9.2 && python analiz/pano.py --dongu 30"

Sol: 200 sensörün son tamamlanmış 5 dk penceresindeki durumu (normal / kayıplı / susan).
Sağ: son 60 dakikada anomali uyarısı veren sensörler ve anomali sayıları (Akış 1).
Çıktı: kanit/pano.png (her yenilemede üzerine yazılır) · --kare ile kanit/pano-<saat>.png olarak da saklar.
"""
import argparse, datetime, os, time
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--dongu", type=int, default=0, help="kaç saniyede bir yenilensin (0 = bir kez çiz)")
ap.add_argument("--kare", action="store_true", help="her çizimi saatli ayrı dosya olarak da sakla")
a = ap.parse_args()
KANIT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "kanit")
RENK = {"normal": "#9bc59d", "kayipli": "#f0b429", "susan": "#d64545", "veri yok": "#dddddd"}
db = MongoClient("mongodb://mongo:27017")["bsm461"]


def ciz():
    simdi = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    durum = {d["sensor_id"]: d for d in db.sensor_durum.find({}, {"_id": 0})}
    uyari = list(db.uyarilar.aggregate([
        {"$match": {"pencere_bit": {"$gte": simdi - datetime.timedelta(minutes=60)}}},
        {"$group": {"_id": "$sensor_id", "anomali": {"$max": "$anomali"}}},
        {"$sort": {"anomali": -1}}, {"$limit": 15}]))
    fig, (sol, sag) = plt.subplots(1, 2, figsize=(13, 5.5), gridspec_kw={"width_ratios": [1.1, 1]})
    for i in range(200):
        sid = f"sensor-{i + 1:03d}"
        d = durum.get(sid, {}).get("durum", "veri yok")
        sol.add_patch(plt.Rectangle((i % 20, 9 - i // 20), 0.92, 0.92, color=RENK[d]))
        if d in ("susan", "kayipli"):
            sol.text(i % 20 + 0.46, 9 - i // 20 + 0.46, f"{i + 1}", ha="center", va="center", fontsize=6)
    sol.set_xlim(0, 20); sol.set_ylim(0, 10); sol.set_aspect("equal"); sol.axis("off")
    say = {k: sum(1 for d in durum.values() if d.get("durum") == k) for k in ("normal", "kayipli", "susan")}
    son_p = max((d["pencere_bas"] for d in durum.values()), default=None)
    sol.set_title(f"Sensör durumu · pencere {son_p:%H:%M} UTC" if son_p else "Sensör durumu · veri yok", fontsize=11)
    sol.legend(handles=[Patch(color=RENK[k], label=f"{k} ({say.get(k, 0)})") for k in ("normal", "kayipli", "susan")],
               loc="upper center", bbox_to_anchor=(0.5, -0.02), ncol=3, frameon=False, fontsize=9)
    if uyari:
        sag.barh([u["_id"] for u in uyari][::-1], [u["anomali"] for u in uyari][::-1], color="#d64545")
        sag.set_xlabel("10 dk penceredeki en yüksek anomali sayısı")
    else:
        sag.text(0.5, 0.5, "son 60 dk'da uyarı yok", ha="center", va="center", transform=sag.transAxes)
    sag.set_title("Son 60 dk anomali uyarıları (Akış 1)", fontsize=11)
    fig.suptitle(f"BSM461 · IoT sensör panosu · {simdi:%Y-%m-%d %H:%M:%S} UTC", fontsize=12)
    fig.tight_layout()
    fig.savefig(os.path.join(KANIT, "pano.png"), dpi=110)
    if a.kare:
        fig.savefig(os.path.join(KANIT, f"pano-{simdi:%H%M}.png"), dpi=110)
    plt.close(fig)
    print(f"{simdi:%H:%M:%S} pano yenilendi · durum {say} · uyarı veren sensör {len(uyari)}")


while True:
    ciz()
    if not a.dongu:
        break
    time.sleep(a.dongu)
