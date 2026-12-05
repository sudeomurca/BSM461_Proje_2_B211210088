# -*- coding: utf-8 -*-
"""Toplu hat betiklerinin (is/t*.py, is/toplu_is.py) ortak parçaları — spark kapsayıcısında çalışır.

Yollar (S3 = kitteki SeaweedFS):
  s3a://ham/iot/tarih=…/*.jsonl        üreticinin yazdığı ham JSON (her gün bir dosya)
  s3a://ham/boyut/iot/sensorler.csv    boyut tablosu (sensor_id, bolge, model, kurulum_yili)
  s3a://islenmis/iot/…                 Parquet çıktıları (biçim/düzen deneyleri, temiz ve karantina)
  s3a://tablolar/iot/…                 Delta tabloları
"""
import csv, datetime, json, os, time, urllib.request

from pyspark.sql import SparkSession, types as T

GRUP = "B211210088"
HAM = "s3a://ham/iot/"
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
ISLENMIS = "s3a://islenmis/iot/"
TABLOLAR = "s3a://tablolar/iot/"
KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))          # /kit
KANIT = os.path.join(KOK, "kanit")
ANALIZ_VERI = os.path.join(KOK, "analiz", "veri")
OLCUM_CSV = os.path.join(KANIT, "olcumler-sude.csv")
OLCUM_ALANLAR = ["tarih", "kisi", "bilesen", "ne", "deger", "birim", "tekrar", "komut", "not"]

# Ham JSON'un şeması elle verilir (Z2): çıkarım bütün veriyi bir kez fazladan okur (t1_bicim.py ölçer).
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("bolge", T.StringType()),
    T.StructField("sicaklik", T.DoubleType()),
    T.StructField("nem", T.DoubleType()),
    T.StructField("titresim", T.DoubleType()),
])
SENSOR_SEMA = T.StructType([
    T.StructField("sensor_id", T.StringType()),
    T.StructField("bolge", T.StringType()),
    T.StructField("model", T.StringType()),
    T.StructField("kurulum_yili", T.IntegerType()),
])


def oturum(ad, **ayar):
    """Spark oturumu. Saat dilimi UTC sabitlenir: olay_zamani UTC'dir ('…Z'), tarih=… klasörleri de UTC günüdür.
    Günün saati soruları Türkiye saatine ayrıca çevrilir (from_utc_timestamp … 'Europe/Istanbul')."""
    b = SparkSession.builder.appName(ad).config("spark.sql.session.timeZone", "UTC")
    for k, v in ayar.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ham_oku(spark):
    """Ham JSON'u elle verilen şemayla okur. Klasördeki tarih=… bölüm sütunu da gelir (adı: tarih)."""
    return spark.read.schema(SEMA).json(HAM)


def sensorler(spark):
    return spark.read.option("header", True).schema(SENSOR_SEMA).csv(BOYUT)


TEMIZ = f"{ISLENMIS}temiz/"
KARANTINA = f"{ISLENMIS}karantina/"


def temizle(spark):
    """Toplu hattın temizleme adımı (Z10 kararı; sayımı ve gerekçesi is/t4_kirli.py ve rapor/10-kirli-veri.md):
      • bire bir aynı satır          → fazladan kopya atılır (bütün alanlara göre tekilleştirme)
      • bolge eksik/boş               → sensorler.csv'deki bölge yazılır
      • sensor_id eksik/boş           → karantina
      • ölçüm alanı boş               → satır tutulur
    Temiz tablo tarih=…/ klasörlerine, her gün tek dosya, zstd ile yazılır. overwrite + tekilleştirme sayesinde
    aynı ham veriyle tekrar çalışınca aynı sonucu verir. Döndürür: (tekilleştirilmiş, boyutla birleşmiş) DataFrame'ler."""
    from pyspark.sql import functions as F
    tekil = ham_oku(spark).drop("tarih").dropDuplicates(ALANLAR)
    boyut = F.broadcast(sensorler(spark).select("sensor_id", F.col("bolge").alias("bolge_boyut")))
    birlesik = tekil.join(boyut, "sensor_id", "left")
    z = F.to_timestamp("olay_zamani")
    hazir = (birlesik.withColumn("bolge", F.coalesce("bolge", "bolge_boyut")).drop("bolge_boyut")
                     .withColumn("olay_zamani", z)
                     .withColumn("tarih", F.to_date(z))
                     .withColumn("saat_tr", F.hour(F.from_utc_timestamp(z, "Europe/Istanbul"))))
    karantina = hazir.filter(F.col("sensor_id").isNull() | F.col("olay_zamani").isNull())
    temiz = hazir.filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
    (temiz.repartition("tarih").write.mode("overwrite").option("compression", "zstd")
          .partitionBy("tarih").parquet(TEMIZ))
    karantina.write.mode("overwrite").option("compression", "zstd").parquet(KARANTINA)
    return tekil, birlesik


# ── ölçüm yardımcıları ─────────────────────────────────────────────────────────
def olc(f, tekrar=1):
    """f'yi `tekrar` kez çalıştırır: (son sonuç, ortalama süre, bütün süreler)."""
    sureler, sonuc = [], None
    for _ in range(tekrar):
        t0 = time.perf_counter()
        sonuc = f()
        sureler.append(time.perf_counter() - t0)
    return sonuc, sum(sureler) / len(sureler), sureler


def s3_boyut(spark, yol):
    """S3'teki bir önekin VERİ dosyası sayısı ve toplam boyutu (_SUCCESS, _delta_log gibi dosyalar hariç)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    adet = boyut = 0
    while it.hasNext():
        f = it.next()
        tam = f.getPath().toString()
        ad = f.getPath().getName()
        if ad.startswith(("_", ".")) or "/_temporary/" in tam or "/_delta_log/" in tam:
            continue
        adet += 1
        boyut += f.getLen()
    return adet, boyut


def s3_sil(spark, yol):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(p):
        fs.delete(p, True)


def son_tarama(spark):
    """Son çalışan sorgunun Scan düğümlerinden: okunan dosya sayısı ve bayt (Spark UI → SQL sekmesinin REST karşılığı)."""
    sc = spark.sparkContext
    time.sleep(1.0)
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql?details=true&planDescription=false&length=1000"
    son = max(json.load(urllib.request.urlopen(url)), key=lambda e: e["id"])
    dosya = bayt = 0
    for dugum in son.get("nodes", []):
        if dugum["nodeName"].startswith("Scan"):
            for m in dugum.get("metrics", []):
                deger = m["value"].split("\n")[0].replace(",", "")
                if m["name"] == "number of files read":
                    dosya += int(float(deger.split()[0]))
                elif m["name"] == "size of files read":
                    sayi, birim = deger.split()[:2]
                    bayt += float(sayi) * {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30}.get(birim, 1)
    return dosya, bayt


def plan_metni(df, kip="formatted"):
    jvm = df.sparkSession._jvm
    return jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(df._jdf.queryExecution(), kip)


# ── biçimlendirme ve kanıt ─────────────────────────────────────────────────────
def tr(x, f=",.0f"):
    return format(x, f).replace(",", "#").replace(".", ",").replace("#", ".")


def mb(b):
    return f"{tr(b / 2**20, ',.1f')} MB"


def kanit_yaz(ad, metin):
    os.makedirs(KANIT, exist_ok=True)
    with open(os.path.join(KANIT, ad), "w", encoding="utf-8") as f:
        f.write(metin.rstrip() + "\n")
    return "kanit/" + ad


def olcum(bilesen, ne, deger, birim, tekrar, komut, not_=""):
    """kanit/olcumler-sude.csv'ye bir ölçüm yazar. Aynı (bilesen, ne) yeniden ölçülürse eski satırın yerine geçer,
    böylece betik ikinci kez çalışınca dosya şişmez ve her satır en son ölçümü gösterir."""
    os.makedirs(KANIT, exist_ok=True)
    satirlar = []
    if os.path.exists(OLCUM_CSV):
        with open(OLCUM_CSV, encoding="utf-8-sig", newline="") as f:      # -sig: dosya BOM'la kaydedilmişse de okunur
            satirlar = [{k: s.get(k, "") for k in OLCUM_ALANLAR} for s in csv.DictReader(f)
                        if not (s.get("bilesen") == bilesen and s.get("ne") == ne)]
    if isinstance(deger, float):
        deger = f"{deger:.4f}".rstrip("0").rstrip(".")
    satirlar.append({"tarih": datetime.date.today().isoformat(), "kisi": "Sude", "bilesen": bilesen, "ne": ne,
                     "deger": deger, "birim": birim, "tekrar": tekrar, "komut": komut, "not": not_})
    gecici = OLCUM_CSV + ".gecici"                    # önce geçiciye yaz, sonra yerine koy: hata dosyayı boşaltamaz
    with open(gecici, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=OLCUM_ALANLAR)
        w.writeheader()
        w.writerows(satirlar)
    os.replace(gecici, OLCUM_CSV)


def kucuk_csv(df, ad):
    """Küçük bir sonuç tablosunu (en fazla birkaç bin satır) grafik için analiz/veri/<ad>.csv olarak yazar."""
    os.makedirs(ANALIZ_VERI, exist_ok=True)
    yol = os.path.join(ANALIZ_VERI, ad)
    satirlar = df.collect()                       # spark kapsayıcısında pandas yok; csv modülü yeter
    with open(yol, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([list(r) for r in satirlar])
    return "analiz/veri/" + ad
