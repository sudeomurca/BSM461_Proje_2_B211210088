# -*- coding: utf-8 -*-
"""Z8 · akışın doğruluğu — spark kapsayıcısında, a3 yeniden oynatmalarından sonra:

    docker compose exec spark spark-submit is/a4_dogruluk.py --ad a3-w8 --tam a3-w10

1) Tam bir kez: watermark'ı hiç olay atmayan oynatmanın (--tam) 5 dk sayımları, Kafka'daki AYNI verinin toplu
   (batch) okunup aynı temizleme + tekilleştirmeyle yeniden sayılmasıyla (sensör, pencere) başına karşılaştırılır.
2) Tekrar etkisi: tekilleştirme olmasaydı kaç (sensör, pencere) sayımı değişirdi.
3) Susan / kayıplı sınıflaması (--ad): üreticinin kuralı bilinir (grup.py: 19'un katı sensör, saatin
   (dakika // 5 + sensör) % 12 == 0 diliminde susar; 31'in katı sensör olayların %36'sını kaybeder) → isabet tablosu.
"""
import argparse, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_fatih import olcum, tr, kanit_yaz
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="sensorler")
ap.add_argument("--ad", default="a3-w8", help="sınıflaması değerlendirilecek oynatma")
ap.add_argument("--tam", default="a3-w10", help="watermark'ın olay atmadığı oynatma (tam bir kez karşılaştırması)")
a = ap.parse_args()
KOMUT = f"spark-submit is/a4_dogruluk.py --konu {a.konu} --ad {a.ad} --tam {a.tam}"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
spark = SparkSession.builder.appName("a4-dogruluk").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
durum = lambda ad: spark.read.format("delta").load(f"s3a://tablolar/iot/akis/{ad}/sensor_durum").filter("tam_pencere")
s = []

# ── 1–2. Kafka'daki veri toplu olarak, akışla aynı temizlemeyle ───────────────
sensorler = spark.read.option("header", True).csv("s3a://ham/boyut/iot/sensorler.csv").select("sensor_id", F.col("bolge").alias("bb"))
ham = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
            .option("startingOffsets", "earliest").load()
            .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
            .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
            .join(F.broadcast(sensorler), "sensor_id", "left")
            .withColumn("bolge", F.coalesce("bolge", "bb")).drop("bb"))
pencere = F.window("olay_zamani", "5 minutes").start.alias("pencere_bas")
tekrarli = ham.groupBy(pencere, "sensor_id").agg(F.count("*").alias("tekrarli"))
tekil = ham.dropDuplicates(ALANLAR).groupBy(pencere, "sensor_id").agg(F.count("*").alias("toplu"))

akis = durum(a.tam).select("pencere_bas", "sensor_id", "olay")
k = (akis.join(tekil, ["pencere_bas", "sensor_id"], "left").join(tekrarli, ["pencere_bas", "sensor_id"], "left")
         .fillna(0, ["toplu", "tekrarli"]).cache())
r = k.agg(F.count("*").alias("n"), F.countDistinct("pencere_bas").alias("pencere"),
          F.sum((F.col("olay") != F.col("toplu")).cast("int")).alias("fark"),
          F.sum(F.abs(F.col("olay") - F.col("toplu"))).alias("fark_toplam"),
          F.sum("olay").alias("akis_olay"), F.sum("toplu").alias("toplu_olay"),
          F.sum((F.col("tekrarli") != F.col("toplu")).cast("int")).alias("tekrar_degisen"),
          F.sum(F.col("tekrarli") - F.col("toplu")).alias("tekrar_fazla")).first()
if not r["n"]:
    raise SystemExit(f"❌ {a.tam}: tam pencere yok (watermark henüz hiçbir pencereyi kesinleştirmedi; daha uzun veri gerekir)")
s.append(f"1) tam bir kez · oynatma {a.tam}: {r['pencere']} tam pencere × 200 sensör = {tr(r['n'])} (sensör, pencere) sayımı")
s.append(f"   akış {tr(r['akis_olay'])} olay ↔ Kafka'dan toplu yeniden sayım {tr(r['toplu_olay'])} olay · farklı sayım: {r['fark']}"
         f" (toplam fark {r['fark_toplam']} olay)")
s.append(f"2) tekilleştirme olmasaydı: {tr(r['tekrar_degisen'])} sayım değişirdi (%{tr(100 * r['tekrar_degisen'] / r['n'], '.1f')}),"
         f" {tr(r['tekrar_fazla'])} fazladan olay")
olcum("Z8", "akis_toplu_farkli_sayim", r["fark"], "(sensör,pencere)", KOMUT, f"{r['n']} sayım · {a.tam}")
olcum("Z8", "akis_olay", r["akis_olay"], "olay", KOMUT, f"tam pencerelerde · {a.tam}")
olcum("Z8", "akis_tekrar_degisen_sayim", r["tekrar_degisen"], "(sensör,pencere)", KOMUT, f"{r['n']} sayımdan · tekilleştirmesiz")

# ── 3. susan / kayıplı sınıflaması ↔ üreticinin kuralı ───────────────────────
no = F.substring("sensor_id", 8, 3).cast("int")
d = (durum(a.ad)
     .withColumn("beklenen", F.when((no % 19 == 0) & (((F.minute("pencere_bas") / 5).cast("int") + no) % 12 == 0), "susan")
                              .when(no % 31 == 0, "kayipli").otherwise("normal"))
     .cache())
tablo = {(x["beklenen"], x["durum"]): x["count"] for x in d.groupBy("beklenen", "durum").count().collect()}
n_p = d.select("pencere_bas").distinct().count()
s.append(f"\n3) sınıflama · oynatma {a.ad}: {n_p} tam pencere · satır: üreticinin kuralı, sütun: akışın kararı")
s.append(f"   {'beklenen':<10}{'susan':>8}{'kayipli':>9}{'normal':>9}")
for b in ("susan", "kayipli", "normal"):
    s.append(f"   {b:<10}" + "".join(f"{tablo.get((b, c), 0):>{w}}" for c, w in (("susan", 8), ("kayipli", 9), ("normal", 9))))
for sinif in ("susan", "kayipli"):
    dogru = tablo.get((sinif, sinif), 0)
    bulunan = sum(v for (b, c), v in tablo.items() if c == sinif)
    gercek = sum(v for (b, c), v in tablo.items() if b == sinif)
    kesinlik, duyarlilik = dogru / bulunan if bulunan else 0, dogru / gercek if gercek else 0
    s.append(f"   {sinif}: kesinlik {tr(kesinlik, '.3f')} ({dogru}/{bulunan}) · duyarlılık {tr(duyarlilik, '.3f')} ({dogru}/{gercek})")
    olcum("Z8", f"siniflama_{sinif}_kesinlik", kesinlik, "oran", KOMUT, f"{dogru}/{bulunan} · {a.ad}")
    olcum("Z8", f"siniflama_{sinif}_duyarlilik", duyarlilik, "oran", KOMUT, f"{dogru}/{gercek} · {a.ad}")
hatali = (d.filter(F.col("beklenen") != F.col("durum")).groupBy("sensor_id", "beklenen", "durum")
           .agg(F.count("*").alias("pencere"), F.min("olay").alias("en_az"), F.max("ortanca").alias("ortanca")).orderBy("sensor_id").collect())
if hatali:
    s.append("   yanlış sınıflanan (sensör · beklenen → akış · pencere sayısı · en az olay · ortanca):")
    s += [f"     {x['sensor_id']} {x['beklenen']} → {x['durum']} · {x['pencere']} · {x['en_az']} · {x['ortanca']}" for x in hatali]
metin = "\n".join(s)
print(metin)
print("→ " + kanit_yaz(f"a4-dogruluk{'' if a.konu == 'sensorler' else '-' + a.konu}.txt", metin))
spark.stop()
