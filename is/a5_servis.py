# -*- coding: utf-8 -*-
"""Z6 · servis deposu ölçümü — araclar kapsayıcısında çalışır (önce: docker compose --profile servis up -d).

    docker compose exec araclar python is/a5_servis.py

Servis sorusu: "bir sensörün son penceresi ve son 24 saatlik 5 dk serisi" (panonun ve bir operatörün soracağı soru).
Gerçek hacim için toplu verinin 14 günü 5 dk pencerelere çevrilip MongoDB'ye yüklenir (bsm461.servis_gecmis;
14 gün × 288 pencere × 200 sensör ≈ 806 bin belge). Susan/kayıplı etiketi yüklenmez: toplu veri 14 güne yayılmış
3 milyon olay, yani sensör başına 5 dk'da ≈ 3,7 olay; %80 kuralı ancak akış hızında (≈ 300 olay) anlamlı. Sonra:
  Mongo index'siz  ↔  Mongo (sensor_id, pencere_bas) index'li  ↔  DuckDB ile S3'teki Parquet (alternatif)
Her biri ısınma turundan sonra N sorgu: p50 / p95 / p99 (ms). Senaryo kartı: p99 ≤ 200 ms.
"""
import argparse, datetime, random, sys, os, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_fatih import olcum, tr, kanit_yaz
import duckdb
from pymongo import MongoClient, ASCENDING, DESCENDING

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=1000, help="Mongo (index'li) için sorgu sayısı")
ap.add_argument("--n-indexsiz", type=int, default=200, help="Mongo (index'siz) için sorgu sayısı (her biri tam tarama)")
ap.add_argument("--n-duckdb", type=int, default=50, help="DuckDB için sorgu sayısı (yavaş)")
ap.add_argument("--yukle", action="store_true", help="servis_gecmis'i baştan yükle (varsayılan: yoksa yükle)")
a = ap.parse_args()
KOMUT = "python is/a5_servis.py"
TEMIZ = "s3://islenmis/iot/temiz/*/*.parquet"

d = duckdb.connect()
d.execute("INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';"
          "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'")
PENCERE_SQL = f"""
WITH sayim AS (
  SELECT sensor_id, time_bucket(INTERVAL 5 MINUTE, olay_zamani) AS pencere_bas, count(*) AS olay
  FROM read_parquet('{TEMIZ}', hive_partitioning=true) GROUP BY 1, 2),
pencereler AS (SELECT DISTINCT pencere_bas FROM sayim),
sensorler AS (SELECT DISTINCT sensor_id FROM sayim),
tam AS (SELECT p.pencere_bas, s.sensor_id, coalesce(c.olay, 0) AS olay
        FROM pencereler p CROSS JOIN sensorler s LEFT JOIN sayim c USING (pencere_bas, sensor_id))
SELECT sensor_id, pencere_bas, olay FROM tam"""

db = MongoClient("mongodb://mongo:27017")["bsm461"]
k = db["servis_gecmis"]
if a.yukle or k.estimated_document_count() == 0:
    k.drop()
    t0 = time.perf_counter()
    satirlar = d.execute(PENCERE_SQL).fetchall()
    belgeler = [{"sensor_id": r[0], "pencere_bas": r[1], "olay": r[2]}
                for r in satirlar]
    for i in range(0, len(belgeler), 20000):
        k.insert_many(belgeler[i:i + 20000], ordered=False)
    print(f"yüklendi: {tr(len(belgeler))} belge · {tr(time.perf_counter() - t0, '.1f')} s")
n_belge = k.estimated_document_count()
son = k.find_one(sort=[("pencere_bas", DESCENDING)])["pencere_bas"]
sensorler = sorted(k.distinct("sensor_id"))
gun_once = son - datetime.timedelta(days=1)


def mongo_sorgu(sid):
    son_p = k.find_one({"sensor_id": sid}, {"_id": 0}, sort=[("pencere_bas", DESCENDING)])
    seri = list(k.find({"sensor_id": sid, "pencere_bas": {"$gte": gun_once}}, {"_id": 0, "pencere_bas": 1, "olay": 1}))
    return son_p, seri


def duck_sorgu(sid):
    q = (f"SELECT time_bucket(INTERVAL 5 MINUTE, olay_zamani) p, count(*) FROM read_parquet('{TEMIZ}', hive_partitioning=true) "
         f"WHERE sensor_id = '{sid}' AND olay_zamani >= TIMESTAMP '{gun_once:%Y-%m-%d %H:%M:%S}' GROUP BY 1")
    return d.execute(q).fetchall()


def olc(f, n):
    r = random.Random(461)
    for _ in range(min(50, n)):                                   # ısınma turu
        f(r.choice(sensorler))
    sureler = []
    for _ in range(n):
        sid = r.choice(sensorler)
        t0 = time.perf_counter()
        f(sid)
        sureler.append((time.perf_counter() - t0) * 1000)
    sureler.sort()
    yuzde = lambda p: sureler[min(len(sureler) - 1, int(p * len(sureler)))]
    return yuzde(0.50), yuzde(0.95), yuzde(0.99)


s = [f"servis sorusu: sensörün son 5 dk penceresi + son 24 saatlik 5 dk serisi (288 pencere)",
     f"bsm461.servis_gecmis: {tr(n_belge)} belge ({len(sensorler)} sensör, son pencere {son})",
     f"\n{'depo':<38}{'sorgu':>7}{'p50':>10}{'p95':>10}{'p99':>10}  (ms)"]
for idx in k.index_information():
    if idx != "_id_":
        k.drop_index(idx)
denemeler = [("mongo_indexsiz", "MongoDB · index yok", mongo_sorgu, a.n_indexsiz, None),
             ("mongo_index", "MongoDB · (sensor_id, pencere_bas) index", mongo_sorgu, a.n,
              [("sensor_id", ASCENDING), ("pencere_bas", DESCENDING)]),
             ("duckdb_s3", "DuckDB · S3'teki Parquet (alternatif)", duck_sorgu, a.n_duckdb, None)]
for kisa, ad, f, n, index in denemeler:
    if index:
        k.create_index(index)
    p50, p95, p99 = olc(f, n)
    s.append(f"{ad:<38}{n:>7}{tr(p50, '.2f'):>10}{tr(p95, '.2f'):>10}{tr(p99, '.2f'):>10}"
             f"   {'✓' if p99 <= 200 else '✗'} p99 ≤ 200 ms")
    for ad_, v in [("p50", p50), ("p95", p95), ("p99", p99)]:
        olcum("Z6", f"servis_{kisa}_{ad_}", v, "ms", KOMUT, f"{ad} · {n} sorgu · {tr(n_belge)} belge", tekrar=n)
metin = "\n".join(s)
print(metin)
print("→ " + kanit_yaz("a5-servis.txt", metin))
