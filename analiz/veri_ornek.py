# -*- coding: utf-8 -*-
"""Ek B (veri sözlüğü) için Kafka'dan ilk N olayı olduğu gibi kaydeder → kanit/veri-ornek.txt

    docker compose exec araclar python analiz/veri_ornek.py --konu sensorler-gec05 --n 5
"""
import argparse, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "araclar"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak import KAFKA
from confluent_kafka import Consumer
from ortak_ayberk import kanit_yaz

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="sensorler")
ap.add_argument("--n", type=int, default=5)
a = ap.parse_args()
c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"veri-ornek-{os.getpid()}", "enable.auto.commit": False,
              "auto.offset.reset": "earliest"})
c.subscribe([a.konu])
satirlar, bos = [], 0
while len(satirlar) < a.n and bos < 5:
    m = c.poll(5)
    if m is None:
        bos += 1
    elif not m.error():
        satirlar.append(f"anahtar={(m.key() or b'').decode()} · bölüm {m.partition()} · {m.value().decode()}")
c.close()
metin = f"Kafka konusu {a.konu} · ilk {len(satirlar)} olay (değiştirilmeden)\n" + "\n".join(satirlar)
print(metin)
print("→ " + kanit_yaz("veri-ornek.txt", metin))
