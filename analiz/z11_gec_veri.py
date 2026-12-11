# -*- coding: utf-8 -*-
"""Z8 (Adım 11.4) + Z11 · geç veri oranı deneyi: kartın oranı (%5) ↔ --gec-orani 0.3, aynı süre, aynı watermark.

Önce (README → 6. bölüm, "Geç veri oranı deneyi"):
  1) iki üretici AYNI ANDA, aynı süre (20 dk), iki ayrı konuya; çıktıları kanit/'e kaydedilir
       uretici.py ... --konu sensorler-gec05 --sure 1200                   > kanit/kirilma-deneyi-gec05-uretici.txt
       uretici.py ... --konu sensorler-gec30 --sure 1200 --gec-orani 0.3   > kanit/kirilma-deneyi-gec30-uretici.txt
  2) her konu, seçtiğimiz watermark'la (W = 8 dk) a3'teki gibi baştan oynatılır
       akis_iot.py --konu sensorler-gecNN --ad gecNN-w8 --watermark-dk 8 --baslangic earliest --hiz-sinir 6000 \
                   --tetik-s 1 --bitince --sorgu 2
     (isteğe bağlı: gec30'u W = 10 dk ile de oynatmak → --ad gec30-w10)
Sonra:
    docker compose exec araclar python analiz/z11_gec_veri.py

Her konu için ölçülen:
  - üreticinin "gönderilen" sayısı (tekrarlar hariç; üreticinin kendi çıktısından)
  - Kafka'daki mesaj (tekrarlar dahil), bire bir tekrar, sensor_id'siz mesaj, geç olay oranı (varış − olay_zamani > 30 s)
  - akış işinin okuduğu satır ve watermark'ın attığı satır (Spark numRowsDroppedByWatermark, a3 ile aynı yöntem)
Çıktı: kanit/kirilma-deneyi-gec-orani.txt ve kanit/olcumler-ayberk.csv
"""
import datetime, json, os, re, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "araclar"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_ayberk import KOK, KANIT, olcum, tr, kanit_yaz

KOMUT = "python analiz/z11_gec_veri.py"
KAYIP_SINIRI = 1.0                                                     # senaryo kartı: en fazla %1
DENEYLER = [  # (etiket, konu, oynatma adı, üretici çıktısı)
    ("kart %5 · W 8 dk", "sensorler-gec05", "gec05-w8", "kirilma-deneyi-gec05-uretici.txt"),
    ("%30 · W 8 dk", "sensorler-gec30", "gec30-w8", "kirilma-deneyi-gec30-uretici.txt"),
    ("%30 · W 10 dk", "sensorler-gec30", "gec30-w10", "kirilma-deneyi-gec30-uretici.txt"),
]


def kafka_oku(konu):
    from ortak import KAFKA
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient
    md = AdminClient({"bootstrap.servers": KAFKA}).list_topics(konu, timeout=10).topics.get(konu)
    if md is None or md.error is not None:
        return None
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"z11-olcum-{os.getpid()}", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    son = {p: c.get_watermark_offsets(TopicPartition(konu, p), timeout=10) for p in md.partitions}
    c.assign([TopicPartition(konu, p, lo) for p, (lo, hi) in son.items()])
    kalan = {p: hi - lo for p, (lo, hi) in son.items()}
    mesajlar = []
    while any(v > 0 for v in kalan.values()):
        for m in c.consume(5000, timeout=5):
            if m.error():
                continue
            kalan[m.partition()] -= 1
            mesajlar.append((m.key(), m.value(), m.timestamp()[1]))
    c.close()
    return mesajlar


def gonderilen(dosya):
    yol = os.path.join(KANIT, dosya)
    if not os.path.exists(yol):
        return None
    m = re.findall(r"toplam ([\d.]+) olay", open(yol, encoding="utf-8", errors="replace").read())
    return int(m[-1].replace(".", "")) if m else None


def oynatma(ad):
    yol = os.path.join(KOK, "analiz", "veri", "akis", f"{ad}-akis2_susan.json")
    if not os.path.exists(yol):
        return None
    ps = json.load(open(yol, encoding="utf-8"))
    girdi = sum(p["numInputRows"] for p in ps)
    atilan = sum(op.get("numRowsDroppedByWatermark", 0) for p in ps for op in p.get("stateOperators", []))
    return girdi, atilan, len(ps)


s = ["Z8 / Z11 · geç veri oranı deneyi · üretici --hiz 200, aynı süre, iki ayrı konu · akış işi a3 ile aynı yöntemle "
     "(yığın başına 6.000 ofset ≈ 30 s) baştan oynatıldı · Akış 2 (5 dk sabit pencere)", ""]
kafka_onbellek = {}
for etiket, konu, ad, uretici_dosya in DENEYLER:
    o = oynatma(ad)
    if o is None:
        s.append(f"{etiket}: oynatma '{ad}' yok, atlandı")
        continue
    if konu not in kafka_onbellek:
        kafka_onbellek[konu] = kafka_oku(konu)
    mesajlar = kafka_onbellek[konu]
    gon = gonderilen(uretici_dosya)
    girdi, atilan, yigin = o
    oran = 100 * atilan / girdi
    on = ad.replace("-", "_")
    s.append(f"── {etiket} · konu {konu} · oynatma {ad} ({yigin} yığın)")
    if gon is not None:
        s.append(f"   üreticinin gönderdiği (tekrarlar hariç): {tr(gon)}")
        olcum("Z8", f"{on}_uretici_gonderilen", gon, "olay", KOMUT, f"kanit/{uretici_dosya} · tekrarlar hariç")
    if mesajlar:
        n = len(mesajlar)
        tekrar = n - len({v for _, v, _ in mesajlar})
        bos = sum(1 for k, _, _ in mesajlar if not k)
        gec, ust_w = [], {}
        for _, v, ts in mesajlar:
            try:
                oz = json.loads(v)["olay_zamani"]
                gec.append(ts / 1000 - datetime.datetime.fromisoformat(oz.replace("Z", "+00:00")).timestamp())
            except Exception:
                pass
        m = len(gec)
        gec_oran = 100 * sum(1 for x in gec if x > 30) / m
        w_dk = 10 if ad.endswith("w10") else 8
        ust = 100 * sum(1 for x in gec if x > w_dk * 60) / m
        s.append(f"   Kafka'da: {tr(n)} mesaj (tekrarlar dahil) · bire bir tekrar {tr(tekrar)} · sensor_id'siz {tr(bos)}"
                 f" · geç (varış − olay_zamani > 30 s) %{tr(gec_oran, '.2f')} · W'den ({w_dk} dk) geç %{tr(ust, '.2f')}"
                 f" · en çok {tr(max(gec), '.0f')} s")
        if gon is not None:
            s.append(f"   Kafka − gönderilen = {tr(n - gon)} (üreticinin iki kez gönderdiği olaylar; 'gönderilen' bunları saymaz)")
        olcum("Z8", f"{on}_kafka_mesaj", n, "mesaj", KOMUT, f"konu {konu}, tekrarlar dahil")
        olcum("Z8", f"{on}_kafka_tekrar", tekrar, "mesaj", KOMUT, "bire bir aynı fazladan mesaj")
        olcum("Z8", f"{on}_gec_orani", gec_oran, "%", KOMUT, "varış − olay_zamani > 30 s")
        olcum("Z8", f"{on}_W_ustu_gecikme", ust, "%", KOMUT, f"varış gecikmesi > {w_dk} dk")
    s.append(f"   akış işi: {tr(girdi)} satır okudu · watermark'ın attığı {tr(atilan)} (%{tr(oran, '.2f')})"
             f" · kayıp ≤ %{tr(KAYIP_SINIRI, '.0f')}: {'✓' if oran <= KAYIP_SINIRI else '✗ SINIR AŞILDI'}")
    olcum("Z8", f"{on}_girdi", girdi, "satır", KOMUT, "akış işinin okuduğu satır (numInputRows)")
    olcum("Z8", f"{on}_atilan", atilan, "satır", KOMUT, "numRowsDroppedByWatermark, Akış 2'nin bütün durumlu operatörleri")
    olcum("Z8", f"{on}_atilan_yuzde", oran, "%", KOMUT, "atılan ÷ girdi")
    s.append("")

metin = "\n".join(s)
print(metin)
print("→ " + kanit_yaz("kirilma-deneyi-gec-orani.txt", metin))
