# -*- coding: utf-8 -*-
"""Z3 / Z8 · üretici onayı (acks) ve idempotent üretici — araclar kapsayıcısında çalışır.

    docker compose exec araclar python is/a2_acks.py

Aynı N mesaj (uretici.py'nin iot olayı biçiminde, ≈ 140 bayt) ayrı bir konuya dört ayarla gönderilir:
acks=0 · acks=1 · acks=all · acks=all + idempotent. Ölçülen: gönderim hızı (mesaj/s, flush dahil), teslim raporu hatası, konuya gerçekten
yazılan mesaj (bölüm ofset farkı), tekrar. Kitte Kafka tek düğüm: acks=1 ile all aynı kopyayı bekler (fark küçük
çıkmalı); üretimde (RF=3) all, ISR'deki bütün kopyaları bekler.
"""
import argparse, json, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "araclar"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak import KAFKA
from ortak_fatih import olcum, tr, kanit_yaz
from confluent_kafka import Producer, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=200_000)
ap.add_argument("--tekrar", type=int, default=3)
a = ap.parse_args()
KOMUT = "python is/a2_acks.py"
KONU = "acks-deneme"

adm = AdminClient({"bootstrap.servers": KAFKA})
if KONU not in adm.list_topics(timeout=10).topics:
    adm.create_topics([NewTopic(KONU, 3, 1)])[KONU].result()
    time.sleep(1)


def ofset_toplam():
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "a2-ofset"})
    t = sum(c.get_watermark_offsets(TopicPartition(KONU, p), timeout=10)[1] for p in range(3))
    c.close()
    return t


def mesaj(i):
    o = {"olay_zamani": "2026-12-06T12:00:00.000Z", "sensor_id": f"sensor-{i % 200 + 1:03d}", "bolge": "Marmara",
         "sicaklik": 21.37, "nem": 51.2, "titresim": 0.201, "no": i}
    return o["sensor_id"].encode(), json.dumps(o).encode()


AYAR = [("acks0", "acks=0", {"acks": "0", "enable.idempotence": False}),
        ("acks1", "acks=1", {"acks": "1", "enable.idempotence": False}),
        ("acksall", "acks=all", {"acks": "all", "enable.idempotence": False}),
        ("acksall_idem", "acks=all + idempotent (uretici.py varsayılanı)", {"acks": "all", "enable.idempotence": True})]
s = [f"konu {KONU} (3 bölüm, tek kopya) · her deneme {tr(a.n)} mesaj · {a.tekrar} tekrar · linger.ms=20, lz4 (uretici.py ile aynı)",
     f"\n{'ayar':<48}{'mesaj/s (ort.)':>16}{'teslim hatası':>15}{'yazılan ÷ gönderilen':>22}"]
for kisa, ad, ayar in AYAR:
    hizlar, hata, yazilan = [], 0, 0
    for _ in range(a.tekrar):
        hatalar = []
        p = Producer({"bootstrap.servers": KAFKA, "linger.ms": 20, "compression.type": "lz4", **ayar})
        once = ofset_toplam()
        t0 = time.perf_counter()
        for i in range(a.n):
            k, v = mesaj(i)
            while True:
                try:
                    p.produce(KONU, key=k, value=v, on_delivery=lambda e, m: e and hatalar.append(e))
                    break
                except BufferError:
                    p.poll(0.05)
            p.poll(0)
        p.flush(60)
        hizlar.append(a.n / (time.perf_counter() - t0))
        hata += len(hatalar)
        yazilan += ofset_toplam() - once
    hiz = sum(hizlar) / len(hizlar)
    oran = yazilan / (a.n * a.tekrar)
    s.append(f"{ad:<48}{tr(hiz):>16}{hata:>15}{tr(oran, '.4f'):>22}   ({' / '.join(tr(x) for x in hizlar)})")
    olcum("Z8", f"uretici_{kisa}_hiz", hiz, "mesaj/s", KOMUT, f"{ad} · {a.n} mesaj · " + " / ".join(f"{x:.0f}" for x in hizlar),
          tekrar=a.tekrar)
    olcum("Z8", f"uretici_{kisa}_yazilan_orani", oran, "oran", KOMUT, f"{ad} · teslim hatası {hata}", tekrar=a.tekrar)
metin = "\n".join(s)
print(metin)
print("→ " + kanit_yaz("a2-acks.txt", metin))
