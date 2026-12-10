# -*- coding: utf-8 -*-
"""Z3 / Z8 · Kafka konusunun ölçümü — araclar kapsayıcısında çalışır.

    docker compose exec araclar python is/a1_kafka.py --konu sensorler sensorler-p6

Her konu için: bölüm başına mesaj (en dolu ÷ ortalama), bölüm başına farklı sensör, birden çok bölüme düşen anahtar
(olmamalı: aynı sensörün sırası tek bölümde korunur), tekrar eden mesaj, gecikme dağılımı
(Kafka'ya varış − olay_zamani; watermark seçiminin dayanağı). Sonuç kanit/a1-kafka.txt ve kanit/olcumler-fatih.csv.
"""
import argparse, datetime, json, os, sys
from collections import Counter, defaultdict

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "araclar"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak import KAFKA
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from ortak_fatih import olcum, tr, kanit_yaz

W_ADAY = [2, 5, 8, 9, 10]                                     # dk


def oku(konu):
    md = AdminClient({"bootstrap.servers": KAFKA}).list_topics(konu, timeout=10).topics[konu]
    bolumler = sorted(md.partitions)
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"a1-olcum-{os.getpid()}", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    son = {p: c.get_watermark_offsets(TopicPartition(konu, p), timeout=10) for p in bolumler}
    c.assign([TopicPartition(konu, p, lo) for p, (lo, hi) in son.items()])
    kalan = {p: hi - lo for p, (lo, hi) in son.items()}
    mesajlar = []
    while any(v > 0 for v in kalan.values()):
        for m in c.consume(5000, timeout=5):
            if m.error():
                continue
            kalan[m.partition()] -= 1
            mesajlar.append((m.partition(), m.key(), m.value(), m.timestamp()[1]))
    c.close()
    return bolumler, mesajlar


ap = argparse.ArgumentParser()
ap.add_argument("--konu", nargs="+", default=["sensorler"])
a = ap.parse_args()
KOMUT = "python is/a1_kafka.py --konu " + " ".join(a.konu)
s = []
for konu in a.konu:
    bolumler, mesajlar = oku(konu)
    n = len(mesajlar)
    if not n:
        s.append(f"{konu}: boş")
        continue
    sayim = Counter(p for p, *_ in mesajlar)
    anahtar_bolum = defaultdict(set)
    for p, k, *_ in mesajlar:
        anahtar_bolum[k].add(p)
    coklu = [k for k, ps in anahtar_bolum.items() if k and len(ps) > 1]      # boş anahtar (kirli kayıt) rastgele bölüme gider
    ort = n / len(bolumler)
    endolu = max(sayim.values()) / ort
    tekrar = n - len({v for _, _, v, _ in mesajlar})
    s.append(f"konu {konu} · {len(bolumler)} bölüm · {tr(n)} mesaj (tekrarlar dahil) · bire bir aynı mesaj {tr(tekrar)}")
    for p in bolumler:
        sens = len({k for q, k, *_ in mesajlar if q == p and k})
        s.append(f"   bölüm {p}: {tr(sayim[p]):>10} mesaj · %{tr(100 * sayim[p] / n, '.1f'):>5} · {sens} sensör")
    s.append(f"   en dolu ÷ ortalama: {tr(endolu, '.3f')} · birden çok bölüme düşen sensör: {len(coklu)}"
             f" · boş anahtarlı (sensor_id yok) mesaj: {tr(sum(1 for _, k, *_ in mesajlar if not k))}, {len(anahtar_bolum.get(b'', ()))} bölüme dağılmış")
    olcum("Z3", f"kafka_{konu}_bolum", len(bolumler), "bölüm", KOMUT)
    olcum("Z3", f"kafka_{konu}_mesaj", n, "mesaj", KOMUT, "tekrarlar dahil")
    olcum("Z3", f"kafka_{konu}_endolu_bolu_ort", endolu, "oran", KOMUT, "bölüm başına mesaj")
    olcum("Z3", f"kafka_{konu}_coklu_bolum_anahtar", len(coklu), "anahtar", KOMUT, "aynı sensor_id birden çok bölümde")
    olcum("Z8", f"kafka_{konu}_tekrar", tekrar, "mesaj", KOMUT, "değeri bire bir aynı fazladan mesaj")

    # gecikme = Kafka'ya varış − olay_zamani (geç olay: üretici olay_zamani'nı 30–600 s geriye atar)
    gec = []
    for _, _, v, ts in mesajlar:
        try:
            oz = json.loads(v)["olay_zamani"]
            t = datetime.datetime.fromisoformat(oz.replace("Z", "+00:00")).timestamp()
            gec.append(ts / 1000 - t)
        except Exception:
            pass
    gec.sort()
    m = len(gec)
    gecikmeli = sum(1 for x in gec if x > 30)
    s.append(f"   gecikme (varış − olay_zamani): ortanca {tr(gec[m // 2], '.2f')} s · 30 s'den fazla: %{tr(100 * gecikmeli / m, '.2f')}"
             f" · en çok {tr(gec[-1], '.0f')} s")
    olcum("Z8", f"kafka_{konu}_gec_orani", 100 * gecikmeli / m, "%", KOMUT, "varış − olay_zamani > 30 s")
    olcum("Z8", f"kafka_{konu}_gec_en_cok", gec[-1], "s", KOMUT)
    for w in W_ADAY:
        oran = 100 * sum(1 for x in gec if x > w * 60) / m
        s.append(f"      watermark {w:>2} dk'dan fazla gecikmeli: %{tr(oran, '.3f')}")
        olcum("Z8", f"kafka_{konu}_gecikme_{w}dk_ustu", oran, "%", KOMUT,
              "varış gecikmesi W'den büyük olayların payı (watermark'ın atacağının üst sınırı değil yaklaşığı)")
    s.append("")

metin = "\n".join(s)
print(metin)
kanit_yaz("a1-kafka.txt", metin)
print("→ kanit/a1-kafka.txt")
