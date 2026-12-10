# -*- coding: utf-8 -*-
"""Z8 AKIŞ HATTI — Kafka 'sensorler' → temizleme → tekilleştirme → anomali → iki pencereli soru → Delta (+ Mongo).

    docker compose exec spark spark-submit is/akis_iot.py                       # canlı, Ctrl+C ile durur
    docker compose exec spark spark-submit is/akis_iot.py --ad w5 --watermark-dk 5 --baslangic earliest \
        --hiz-sinir 6000 --bitince                                               # Kafka'daki veriyi yeniden oynat

Akış 1 (eşik)  : son 10 dk'da (1 dk kayarak) anomalisi olan sensörler · update modu → uyarı pencere kapanmadan çıkar
Akış 2 (susan) : 5 dk sabit pencerede sensör başına mesaj · append modu → pencere kesinleşince susan / kayıplı
Tanımlar PROJE.md → "Ortak tanımlar". Ortanca tablosu toplu işin temiz tablosundan, toplu işle aynı ifadeyle.
Çıktılar (Delta'ya yığın numarasıyla idempotent ekleme; Mongo'ya (sensor_id, pencere_bas) anahtarlı upsert):
  s3a://tablolar/iot/akis/<ad>/uyarilar · s3a://tablolar/iot/akis/<ad>/sensor_durum
  --mongo ile ayrıca MongoDB bsm461.uyarilar / bsm461.sensor_durum (upsert)
Bitişte ilerleme özeti kanit/akis-<ad>.txt (girdi, watermark'ın attığı satır, yığın süreleri).
"""
import argparse, datetime, json, os, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="iot", choices=["iot"])
ap.add_argument("--konu", default="sensorler")
ap.add_argument("--ad", default="canli", help="çıktı ve checkpoint alt klasörü (deneyler birbirine karışmasın)")
ap.add_argument("--watermark-dk", type=float, default=8.0)
ap.add_argument("--tetik-s", type=int, default=30)
ap.add_argument("--baslangic", default="latest", choices=["latest", "earliest"])
ap.add_argument("--hiz-sinir", type=int, default=0, help="maxOffsetsPerTrigger (yeniden oynatmada gerçek zamanı taklit eder)")
ap.add_argument("--bitince", action="store_true", help="yeni veri gelmeyince dur (yeniden oynatma)")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra dursun (0 = Ctrl+C)")
ap.add_argument("--ckpt", default="yerel", choices=["yerel", "s3"],
                help="checkpoint yeri: yerel disk (/tmp, kapsayıcı içinde) ya da S3 (her yığında durum S3'e yazılır, yavaş)")
ap.add_argument("--sorgu", default="ikisi", choices=["ikisi", "1", "2"], help="hangi akış soruları çalışsın")
ap.add_argument("--mongo", action="store_true", help="sonuçları MongoDB'ye de yaz (--profile servis)")
ap.add_argument("--titresim-esik", type=float, default=1.0)
ap.add_argument("--sicaklik-sapma", type=float, default=10.0)
ap.add_argument("--kayipli-oran", type=float, default=0.8)
a = ap.parse_args()

KAFKA, KONU = "kafka:29092", a.konu
TEMIZ, BOYUT = "s3a://islenmis/iot/temiz/", "s3a://ham/boyut/iot/sensorler.csv"
CIKTI = f"s3a://tablolar/iot/akis/{a.ad}/"
CKPT = (f"s3a://islenmis/_checkpoint/akis_iot/{a.ad}/" if a.ckpt == "s3" else f"/tmp/akis_iot_ckpt/{a.ad}/")
KANIT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "kanit")
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
W = f"{round(a.watermark_dk * 60)} seconds"

spark = (SparkSession.builder.appName(f"akis-iot-{a.ad}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.streaming.numRecentProgressUpdates", "100000")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# ── statik tablolar ────────────────────────────────────────────────────────────
sensorler = spark.read.option("header", True).csv(BOYUT).select("sensor_id", F.col("bolge").alias("bolge_boyut")).cache()
try:
    temiz = spark.read.parquet(TEMIZ)
except Exception:
    raise SystemExit("❌ temiz tablo yok: önce README → 4. Toplu hat (0 ve 4. adımlar) çalışmalı")
ortanca = (temiz.filter(F.col("titresim") <= a.titresim_esik).groupBy("bolge", "saat_tr")
                .agg(F.expr("percentile_approx(sicaklik, 0.5)").alias("bolge_saat_ortanca")).cache())
print(f"ortanca tablosu: {ortanca.count()} satır · sensör listesi: {sensorler.count()} satır")

# Akış 2'de tamamlanmış pencere: başlangıcı, akışa ilk olayın vardığı andan sonra olan pencere.
# Sınır checkpoint'in yanında saklanır: iş çöküp checkpoint'ten devam edince sınır değişmez.
SINIR = os.path.join(CKPT, "baslangic.txt") if not CKPT.startswith("s3a") else None
if SINIR and os.path.exists(SINIR):
    baslangic = datetime.datetime.fromisoformat(open(SINIR).read().strip())
elif a.baslangic == "earliest":
    baslangic = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", KONU)
                      .option("startingOffsets", "earliest").load().agg(F.min("timestamp")).first()[0])
else:
    baslangic = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
if SINIR and not os.path.exists(SINIR):
    os.makedirs(CKPT, exist_ok=True)
    open(SINIR, "w").write(baslangic.isoformat())
print(f"tamamlanmış pencere sınırı: {baslangic} (UTC)")

# ── akış: oku → temizle → tekilleştir → işaretle ─────────────────────────────
okuyucu = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", KONU)
                .option("startingOffsets", a.baslangic).option("failOnDataLoss", "false"))
if a.hiz_sinir:
    okuyucu = okuyucu.option("maxOffsetsPerTrigger", a.hiz_sinir)


def isaretli_akis():
    o = (okuyucu.load()
         .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
         .select("o.*")
         .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
         .filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())      # toplu kararla aynı
         .join(F.broadcast(sensorler), "sensor_id", "left")
         .withColumn("bolge", F.coalesce("bolge", "bolge_boyut")).drop("bolge_boyut")
         .withColumn("saat_tr", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
         .withWatermark("olay_zamani", W)
         .dropDuplicatesWithinWatermark(ALANLAR))                                       # %0,2 çift gönderim
    return (o.join(F.broadcast(ortanca), ["bolge", "saat_tr"], "left")
             .withColumn("anomali", ((F.col("titresim") > a.titresim_esik)
                                     | (F.col("sicaklik") > F.col("bolge_saat_ortanca") + a.sicaklik_sapma)).cast("int")))


# ── çıktı yardımcıları ────────────────────────────────────────────────────────
def delta_ekle(df, yol, sorgu, bid):
    """Idempotent ekleme: Delta (txnAppId, txnVersion) çiftini günlüğe yazar; aynı yığın yeniden oynatılırsa
    (çökme sonrası checkpoint'ten devam) bu sürüm zaten işlenmiş sayılır ve ikinci kez eklenmez → tam bir kez."""
    (df.write.format("delta").mode("append")
       .option("txnAppId", f"{a.ad}-{sorgu}").option("txnVersion", bid).save(yol))


def mongo_upsert(koleksiyon, satirlar, anahtar):
    if not a.mongo or not satirlar:
        return
    from pymongo import MongoClient, UpdateOne
    db = MongoClient("mongodb://mongo:27017")["bsm461"]
    # upsert filtresi anahtarı arar: index yoksa her yığında koleksiyon baştan taranır (a5: index'siz p99 2,9 s)
    db[koleksiyon].create_index([(k, 1) for k in anahtar], unique=True)   # zaten varsa bir şey yapmaz
    db[koleksiyon].bulk_write([UpdateOne({k: r[k] for k in anahtar}, {"$set": r}, upsert=True) for r in satirlar])


def satir_dict(r):
    return {k: (v.replace(tzinfo=datetime.timezone.utc) if isinstance(v, datetime.datetime) else v)
            for k, v in r.asDict().items()}


# ── Akış 1: eşik — son 10 dk'da anomali ───────────────────────────────────────
def yaz1(df, bid):
    u = (df.filter(F.col("anomali") > 0)
           .select("sensor_id", F.col("pencere.start").alias("pencere_bas"), F.col("pencere.end").alias("pencere_bit"),
                   "olay", "anomali", "son_anomali")
           .withColumn("yazim_zamani", F.current_timestamp())
           .withColumn("gecikme_s", F.col("yazim_zamani").cast("double") - F.col("son_anomali").cast("double"))
           .cache())
    if u.count():
        delta_ekle(u, CIKTI + "uyarilar", "akis1", bid)
        mongo_upsert("uyarilar", [satir_dict(r) for r in u.collect()], ["sensor_id", "pencere_bas"])
    u.unpersist()


# ── Akış 2: susan / kayıplı — 5 dk sabit pencere ──────────────────────────────
def yaz2(df, bid):
    sayim = df.select(F.col("pencere.start").alias("pencere_bas"), "sensor_id", "olay", "anomali").cache()
    pencereler = sayim.select("pencere_bas").distinct()
    tam = (pencereler.crossJoin(sensorler.select("sensor_id"))                    # 0 mesajlı sensör de satır olsun
                     .join(sayim, ["pencere_bas", "sensor_id"], "left")
                     .fillna(0, ["olay", "anomali"]))
    ort = tam.groupBy("pencere_bas").agg(F.expr("percentile_approx(olay, 0.5)").alias("ortanca"))
    sonuc = (tam.join(ort, "pencere_bas")
                .withColumn("pencere_bit", F.col("pencere_bas") + F.expr("INTERVAL 5 MINUTES"))
                .withColumn("tam_pencere", F.col("pencere_bas") >= F.lit(baslangic))
                .withColumn("durum", F.when(F.col("olay") == 0, "susan")
                                      .when(F.col("olay") < F.col("ortanca") * a.kayipli_oran, "kayipli")
                                      .otherwise("normal"))
                .withColumn("yazim_zamani", F.current_timestamp())
                .withColumn("gecikme_s", F.col("yazim_zamani").cast("double") - F.col("pencere_bit").cast("double"))
                .cache())
    if sonuc.count():
        delta_ekle(sonuc, CIKTI + "sensor_durum", "akis2", bid)
        son = [satir_dict(r) for r in sonuc.filter("tam_pencere").collect()]
        mongo_upsert("sensor_durum", son, ["sensor_id"])                                    # sensör başına son hâl
        mongo_upsert("sensor_durum_gecmis", son, ["sensor_id", "pencere_bas"])
    sayim.unpersist(); sonuc.unpersist()


sorgular = []
if a.sorgu in ("ikisi", "1"):
    sorgular.append(isaretli_akis().groupBy(F.window("olay_zamani", "10 minutes", "1 minute").alias("pencere"), "sensor_id")
                    .agg(F.count("*").alias("olay"), F.sum("anomali").alias("anomali"),
                         F.max(F.when(F.col("anomali") == 1, F.col("olay_zamani"))).alias("son_anomali"))
                    .writeStream.queryName("akis1_esik").outputMode("update").foreachBatch(yaz1)
                    .option("checkpointLocation", CKPT + "akis1").trigger(processingTime=f"{a.tetik_s} seconds").start())
if a.sorgu in ("ikisi", "2"):
    sorgular.append(isaretli_akis().groupBy(F.window("olay_zamani", "5 minutes").alias("pencere"), "sensor_id")
                    .agg(F.count("*").alias("olay"), F.sum("anomali").alias("anomali"))
                    .writeStream.queryName("akis2_susan").outputMode("append").foreachBatch(yaz2)
                    .option("checkpointLocation", CKPT + "akis2").trigger(processingTime=f"{a.tetik_s} seconds").start())
print(f"akış başladı · watermark {W} · tetik {a.tetik_s} s · çıktı {CIKTI}")

t0, bos = time.time(), 0
try:
    while all(q.isActive for q in sorgular):
        time.sleep(5)
        if a.sure and time.time() - t0 > a.sure:
            break
        if a.bitince:
            son = [q.lastProgress for q in sorgular]
            bos = bos + 1 if all(p and p["numInputRows"] == 0 for p in son) else 0
            if bos >= 3:
                break
except KeyboardInterrupt:
    pass

# ── özet: watermark'ın attığı satırlar, girdi, yığın süreleri ─────────────────
ozet = [f"akış özeti · ad {a.ad} · watermark {a.watermark_dk} dk · tetik {a.tetik_s} s · checkpoint {a.ckpt} · başlangıç {a.baslangic}"
        f" · hız sınırı {a.hiz_sinir or '—'} · süre {time.time() - t0:.0f} s"]
for q in sorgular:
    ps = q.recentProgress
    girdi = sum(p["numInputRows"] for p in ps)
    atilan = {}                                   # operatör adı → watermark'ın attığı geç satır
    for p in ps:
        for op in p.get("stateOperators", []):
            atilan[op.get("operatorName", "?")] = atilan.get(op.get("operatorName", "?"), 0) + op.get("numRowsDroppedByWatermark", 0)
    sureler = sorted(p["durationMs"].get("triggerExecution", 0) for p in ps if p["numInputRows"])
    durum = max((sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators", [])) for p in ps), default=0)
    if q.exception():
        ozet.append(f"  {q.name}: HATAYLA DURDU → {str(q.exception()).splitlines()[0][:200]}")
    ozet.append(f"  {q.name}: yığın {len(ps)} · girdi {girdi} satır · watermark'ın attığı {atilan}"
                f" · durum satırı en çok {durum}"
                + (f" · yığın süresi ortanca {sureler[len(sureler)//2]} ms, en çok {sureler[-1]} ms" if sureler else ""))
    ilerleme = os.path.join(os.path.dirname(KANIT), "analiz", "veri", "akis")
    os.makedirs(ilerleme, exist_ok=True)
    with open(os.path.join(ilerleme, f"{a.ad}-{q.name}.json"), "w", encoding="utf-8") as f:
        json.dump(ps, f)
for q in sorgular:
    q.stop()
metin = "\n".join(ozet)
print(metin)
with open(os.path.join(KANIT, f"akis-{a.ad}.txt"), "w", encoding="utf-8") as f:
    f.write(metin + "\n")
spark.stop()
