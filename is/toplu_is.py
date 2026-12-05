# -*- coding: utf-8 -*-
"""ADIM 8 · Z5 TOPLU HAT — ham JSON → temizleme → sensorler.csv ile join → toplulaştırma → Delta tabloları.

    docker compose exec spark spark-submit is/toplu_is.py --sablon iot                 # önce toplu veri üretilmeli
    docker compose exec spark spark-submit is/toplu_is.py --sablon iot --bekle 300     # + Spark UI 5 dk açık
    docker compose exec spark spark-submit is/toplu_is.py --sablon iot --olc           # + performans kararı ölçümü
    docker compose exec spark spark-submit is/toplu_is.py --sablon iot --tahmin        # yalnız boyut tahmini

Girdi : s3a://ham/iot/ (ham JSON). İş önce temizler (ortak_toplu.temizle: tekilleştirme, bölge düzeltme,
        karantina) ve s3a://islenmis/iot/temiz/ tablosunu yazar; --temiz-hazir bu adımı atlar.
        s3a://ham/boyut/iot/sensorler.csv (200 satır: sensor_id, bolge, model, kurulum_yili)
Sorular (PROJE.md → "Sorularımız"):
  Toplu 1  Bölgeye ve günün saatine (Türkiye saati) göre sıcaklık deseni nasıl?
  Toplu 2  Model bazında anomali sıklığı ve sensör başına veri kaybı oranı nedir? (sensorler.csv ile join)
Anomali tanımı (PROJE.md → "Ortak tanımlar"; eşikler parametre, varsayılanlar kanit/anomali-dagilim.txt'deki ölçüme dayanır):
  anomali = titresim > --titresim-esik   YA DA   sicaklik > (bölge × saat ortancası) + --sicaklik-sapma
Veri kaybı oranı (sensör başına): 1 − sensörün ölçüm sayısı ÷ bütün sensörlerin ortanca ölçüm sayısı (en az 0).
Çıktılar:
  s3a://tablolar/iot/toplu1_bolge_saat · toplu2_sensor · toplu2_model   (Delta)
  analiz/veri/toplu1_bolge_saat.csv · toplu2_sensor.csv · toplu2_model.csv · toplu2_kayip_turu.csv (küçük)
  kanit/explain-1.txt (Toplu 2) · kanit/explain-2.txt (Toplu 1) · kanit/anomali-dagilim.txt · kanit/toplu-is.txt
  --olc ile: kanit/performans-karari.txt — karar: bölge×saat ortanca tablosunu açıkça broadcast etmek.
             A otomatik broadcast kapalı · B Spark'ın kendi seçimi · C broadcast ipucu; ısınma turundan sonra
             7 tur dönüşümlü: süre, shuffle baytı, görev sayısı, son plandaki join türleri
"""
import argparse, json, re, time, urllib.request
from pyspark.sql import functions as F
from ortak_toplu import (BOYUT, ISLENMIS, TABLOLAR, TEMIZ, KARANTINA, oturum, sensorler, temizle, olc, plan_metni,
                         tr, mb, kanit_yaz, kucuk_csv, olcum)

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="iot", choices=["iot"], help="bu proje yalnızca iot şablonunu kullanır")
ap.add_argument("--titresim-esik", type=float, default=1.0)
ap.add_argument("--sicaklik-sapma", type=float, default=10.0, help="°C, bölge × saat ortancasının üstünde")
ap.add_argument("--olc", action="store_true", help="performans kararını ölç (broadcast açık ↔ kapalı)")
ap.add_argument("--tekrar", type=int, default=7)
ap.add_argument("--bekle", type=int, default=0, help="sonda Spark UI için kaç saniye beklensin")
ap.add_argument("--temiz-hazir", action="store_true",
                help="temizleme adımını atla: temiz tablo bu veriden zaten yazıldıysa (ör. t4_kirli.py çalıştıysa)")
ap.add_argument("--tahmin", action="store_true",
                help="yalnızca Spark'ın ortanca tablosu için boyut tahminini ölç ve çık (performans kararının dayanağı)")
a = ap.parse_args()
KOMUT = "spark-submit is/toplu_is.py --sablon iot"
T_ESIK, S_SAPMA = a.titresim_esik, a.sicaklik_sapma

spark = oturum("toplu-iot")
temiz = lambda: spark.read.parquet(f"{ISLENMIS}temiz/")
s = []

if a.tahmin:
    # Spark join stratejisini, çalıştırmadan önce optimize edilmiş plandaki boyut tahminine göre seçer.
    tt = temiz()
    ort = (tt.filter(F.col("titresim") <= T_ESIK).groupBy("bolge", "saat_tr")
             .agg(F.expr("percentile_approx(sicaklik, 0.5)").alias("bolge_saat_ortanca")))
    tahmin = int(str(ort._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()))
    girdi = int(str(tt._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()))
    esik = int(spark.conf.get("spark.sql.autoBroadcastJoinThreshold").rstrip("b"))   # Spark "10485760b" biçiminde verir
    gercek = ort.count()
    metin = (f"Spark'ın bölge×saat ortanca tablosu için join öncesi boyut tahmini: {tr(tahmin)} bayt ({mb(tahmin)})\n"
             f"temiz tablo girdisinin tahmini: {tr(girdi)} bayt ({mb(girdi)})\n"
             f"otomatik broadcast eşiği (spark.sql.autoBroadcastJoinThreshold): {tr(esik)} bayt ({mb(esik)})\n"
             f"tablonun gerçek satır sayısı: {gercek}\n"
             f"sonuç: tahmin eşiğin {'ÜSTÜNDE → Spark kendiliğinden broadcast etmez' if tahmin > esik else 'altında'}")
    olcum("Z5", "broadcast_ortanca_tahmini", tahmin, "bayt", 1, KOMUT + " --tahmin",
          f"optimizedPlan.stats.sizeInBytes · gerçek {gercek} satır · eşik {esik} bayt")
    print(metin)
    print("\n→ " + kanit_yaz("broadcast-tahmini.txt", metin))
    spark.stop()
    raise SystemExit(0)

# ── 0. Temizleme: ham JSON → temiz Parquet (+ karantina) ──────────────────────
if not a.temiz_hazir:
    t0 = time.perf_counter()
    temizle(spark)
    s.append(f"temizleme: s3a://ham/iot/ → {TEMIZ} ({tr(temiz().count())} satır) · karantina → {KARANTINA}"
             f" · {tr(time.perf_counter() - t0, '.1f')} s\n")

# ── 0. Anomali eşiğinin dayanağı: dağılım ölçümü ──────────────────────────────
t = temiz()
q = t.select(F.expr("percentile_approx(titresim, array(0.5, 0.99, 0.999, 0.9999), 10000)")).first()[0]
kova = (t.filter(F.col("titresim").isNotNull())
         .groupBy((F.floor(F.col("titresim") * 4) / 4).alias("kova")).count().orderBy("kova").collect())
d = ["titresim dağılımı (temiz tablo):",
     "  yüzdelikler  p50={} · p99={} · p99,9={} · p99,99={}".format(*[tr(x, '.3f') for x in q]),
     "  0,25'lik kovalar (alt sınır → satır):"]
d += [f"    {tr(r['kova'], '.2f'):>6} → {tr(r['count']):>10}" for r in kova]
ortanca = (t.filter(F.col("titresim") <= T_ESIK)
            .groupBy("bolge", "saat_tr").agg(F.expr("percentile_approx(sicaklik, 0.5)").alias("bolge_saat_ortanca")))
iki = (t.join(F.broadcast(ortanca), ["bolge", "saat_tr"], "left")
        .withColumn("sapma", F.col("sicaklik") - F.col("bolge_saat_ortanca"))
        .agg(F.sum(F.when(F.col("titresim") > T_ESIK, 1).otherwise(0)).alias("t"),
             F.sum(F.when(F.col("sapma") > S_SAPMA, 1).otherwise(0)).alias("s"),
             F.sum(F.when((F.col("titresim") > T_ESIK) & (F.col("sapma") > S_SAPMA), 1).otherwise(0)).alias("ikisi"),
             F.max(F.when(F.col("titresim") <= T_ESIK, F.col("sapma"))).alias("normal_max_sapma"))
        .first())
d.append(f"\neşikler: titresim > {tr(T_ESIK, '.2f')} · sıcaklık sapması > {tr(S_SAPMA, '.1f')} °C")
d.append(f"  titresim koşulu: {tr(iki['t'])} satır · sapma koşulu: {tr(iki['s'])} satır · ikisi birden: {tr(iki['ikisi'])} satır")
d.append(f"  titresimi eşiğin altındaki satırlarda en büyük sıcaklık sapması: {tr(iki['normal_max_sapma'] or 0, '.2f')} °C")
kanit_yaz("anomali-dagilim.txt", "\n".join(d))
s += d
for ad, x in zip(["p50", "p99", "p999", "p9999"], q):
    olcum("Z5", f"titresim_{ad}", x, "titresim birimi", 1, KOMUT, "percentile_approx · temiz tablo")
olcum("Z5", "anomali_titresim_kosulu", iki["t"], "satır", 1, KOMUT, f"titresim > {T_ESIK}")
olcum("Z5", "anomali_sapma_kosulu", iki["s"], "satır", 1, KOMUT, f"sicaklik > bölge×saat ortancası + {S_SAPMA} °C")
olcum("Z5", "anomali_iki_kosul_birden", iki["ikisi"], "satır", 1, KOMUT)


# ── 1. Sorgular ────────────────────────────────────────────────────────────────
def isaretle(t):
    """Her ölçüme anomali bayrağı: bölge × saat ortancası küçük bir tablodur → broadcast join."""
    ort = (t.filter(F.col("titresim") <= T_ESIK)
            .groupBy("bolge", "saat_tr").agg(F.expr("percentile_approx(sicaklik, 0.5)").alias("bolge_saat_ortanca")))
    return (t.join(F.broadcast(ort), ["bolge", "saat_tr"], "left")
             .withColumn("anomali", (F.col("titresim") > T_ESIK)
                         | (F.col("sicaklik") > F.col("bolge_saat_ortanca") + S_SAPMA)))


def toplu1(t):
    """Bölge × saat: anomali olmayan ölçümlerin ortalama sıcaklığı. titresim filtresi Parquet okuyucusuna itilir."""
    normal = t.filter((F.col("titresim") <= T_ESIK) & F.col("sicaklik").isNotNull())
    return (normal.groupBy("bolge", "saat_tr")
                  .agg(F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                       F.round(F.avg("nem"), 1).alias("ort_nem"),
                       F.count("*").alias("olcum"))
                  .orderBy("bolge", "saat_tr"))


def toplu2_sensor(t, boyut):
    """Sensör başına ölçüm, anomali ve veri kaybı oranı; model bilgisi sensorler.csv'den (join)."""
    sensor = (isaretle(t).groupBy("sensor_id")
                         .agg(F.count("*").alias("olcum"),
                              F.sum(F.col("anomali").cast("int")).alias("anomali")))
    beklenen = sensor.agg(F.expr("percentile_approx(olcum, 0.5)")).first()[0]
    return (sensor.join(boyut, "sensor_id")
                  .withColumn("beklenen", F.lit(beklenen))
                  .withColumn("kayip_orani", F.round(F.greatest(F.lit(0.0), 1 - F.col("olcum") / F.lit(beklenen)), 4))
                  .withColumn("anomali_orani", F.round(F.col("anomali") / F.col("olcum"), 5))
                  .orderBy(F.desc("anomali_orani")))


def toplu2_model(sensor_df):
    return (sensor_df.groupBy("model")
                     .agg(F.count("*").alias("sensor"),
                          F.sum("olcum").alias("olcum"),
                          F.sum("anomali").alias("anomali"),
                          F.round(F.sum("anomali") / F.sum("olcum") * 1000, 2).alias("anomali_binde"),
                          F.round(F.avg("kayip_orani") * 100, 2).alias("ort_kayip_yuzde"),
                          F.sum(F.when(F.col("kayip_orani") > 0.05, 1).otherwise(0)).alias("kayip_5ten_fazla_sensor"),
                          F.sum(F.when(F.col("anomali_orani") > 0.01, 1).otherwise(0)).alias("anomali_1den_fazla_sensor"))
                     .orderBy(F.desc("anomali_binde")))


boyut = sensorler(spark)
t0 = time.perf_counter()
t1_df = toplu1(temiz())
t2s_df = toplu2_sensor(temiz(), boyut)
t2m_df = toplu2_model(t2s_df)
for df, ad in [(t1_df, "toplu1_bolge_saat"), (t2s_df, "toplu2_sensor"), (t2m_df, "toplu2_model")]:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{TABLOLAR}{ad}")
    kucuk_csv(spark.read.format("delta").load(f"{TABLOLAR}{ad}"), f"{ad}.csv")
t_is = time.perf_counter() - t0
olcum("Z5", "toplu_is_suresi", t_is, "s", 1, KOMUT, "üç sonuç tablosunun Delta'ya yazılması (CSV dökümü dahil)")

r1 = spark.read.format("delta").load(f"{TABLOLAR}toplu1_bolge_saat")
genlik = (r1.groupBy("bolge").agg(F.min("ort_sicaklik").alias("en_dusuk"), F.max("ort_sicaklik").alias("en_yuksek"),
                                  F.max(F.struct("ort_sicaklik", "saat_tr")).getField("saat_tr").alias("en_sicak_saat"),
                                  F.min(F.struct("ort_sicaklik", "saat_tr")).getField("saat_tr").alias("en_serin_saat"))
            .withColumn("genlik", F.round(F.col("en_yuksek") - F.col("en_dusuk"), 2)).orderBy(F.desc("en_yuksek")).collect())
s.append("\nToplu 1 · bölge başına günlük sıcaklık döngüsü (anomali olmayan ölçümler, Türkiye saati):")
s.append(f"   {'bölge':<14}{'en düşük':>9}{'saat':>6}{'en yüksek':>11}{'saat':>6}{'genlik':>8}")
for r in genlik:
    s.append(f"   {r['bolge']:<14}{tr(r['en_dusuk'], '.2f'):>9}{r['en_serin_saat']:>6}{tr(r['en_yuksek'], '.2f'):>11}"
             f"{r['en_sicak_saat']:>6}{tr(r['genlik'], '.2f'):>8}")
    olcum("Z5", f"toplu1_{r['bolge']}_genlik", r["genlik"], "°C", 1, KOMUT,
          f"saatlik ortalamanın en yüksek − en düşük değeri · en sıcak {r['en_sicak_saat']}:00 · en serin {r['en_serin_saat']}:00")

r2m = spark.read.format("delta").load(f"{TABLOLAR}toplu2_model").collect()
s.append("\nToplu 2 · model bazında:")
s.append(f"   {'model':<8}{'sensör':>7}{'ölçüm':>11}{'anomali':>9}{'binde':>8}{'ort. kayıp':>12}{'kayıp>%5 sensör':>17}"
         f"{'anomali>%1 sensör':>19}")
for r in r2m:
    s.append(f"   {r['model']:<8}{r['sensor']:>7}{tr(r['olcum']):>11}{tr(r['anomali']):>9}{tr(r['anomali_binde'], '.2f'):>8}"
             f"{'%' + tr(r['ort_kayip_yuzde'], '.2f'):>12}{r['kayip_5ten_fazla_sensor']:>17}{r['anomali_1den_fazla_sensor']:>19}")
    olcum("Z5", f"toplu2_{r['model']}_anomali_binde", r["anomali_binde"], "‰", 1, KOMUT, f"{r['sensor']} sensör · {r['anomali']} anomali")
    olcum("Z5", f"toplu2_{r['model']}_anomali_1den_fazla_sensor", r["anomali_1den_fazla_sensor"], "sensör", 1, KOMUT,
          "anomali oranı %1'den yüksek sensör sayısı")
    olcum("Z5", f"toplu2_{r['model']}_ort_kayip", r["ort_kayip_yuzde"], "%", 1, KOMUT)
r2s = spark.read.format("delta").load(f"{TABLOLAR}toplu2_sensor")
s.append("\nToplu 2 · anomali oranı en yüksek 12 sensör:")
for r in r2s.orderBy(F.desc("anomali_orani")).limit(12).collect():
    s.append(f"   {r['sensor_id']} {r['model']:<7} {r['bolge']:<13} anomali {tr(r['anomali']):>5} / {tr(r['olcum']):>6}"
             f" = %{tr(r['anomali_orani'] * 100, '.2f')}")
s.append("\nToplu 2 · veri kaybı oranı en yüksek 12 sensör (beklenen = ortanca ölçüm sayısı):")
for r in r2s.orderBy(F.desc("kayip_orani")).limit(12).collect():
    s.append(f"   {r['sensor_id']} {r['model']:<7} {tr(r['olcum']):>6} / {tr(r['beklenen']):>6} → kayıp %{tr(r['kayip_orani'] * 100, '.1f')}")
kayip_dag = r2s.agg(F.sum(F.when(F.col("kayip_orani") > 0.05, 1).otherwise(0)).alias("k5"),
                    F.sum(F.when(F.col("kayip_orani") > 0.15, 1).otherwise(0)).alias("k15"), F.first("beklenen")).first()
s.append(f"   kaybı %5'ten fazla sensör: {kayip_dag['k5']} · %15'ten fazla: {kayip_dag['k15']} · beklenen: {tr(kayip_dag[2])}")
# Kaybın türü: saatin 5 dakikalık dilimlerinde (12 dilim) ölçüm sayısı. Belli bir dilimde hiç ölçüm yoksa sensör
# o dilimde düzenli olarak susuyor demektir; dilimler eşitse kayıp zamana yayılmıştır (rastgele mesaj kaybı).
kayipli = [r["sensor_id"] for r in r2s.filter(F.col("kayip_orani") > 0.05).select("sensor_id").collect()]
dilim = (temiz().filter(F.col("sensor_id").isin(kayipli))
                .groupBy("sensor_id", (F.minute("olay_zamani") / 5).cast("int").alias("dilim")).count()
                .groupBy("sensor_id").agg(F.count("*").alias("dolu_dilim"), F.min("count").alias("en_az"),
                                          F.max("count").alias("en_cok"), F.sum("dilim").alias("dilim_toplami"))
                .join(r2s.select("sensor_id", "model", "kayip_orani"), "sensor_id")
                # tek boş dilim varsa numarası: 0+1+…+11 = 66 eksi dolu dilimlerin toplamı
                .withColumn("bos_dilim", F.when(F.col("dolu_dilim") == 11, 66 - F.col("dilim_toplami")))
                .drop("dilim_toplami")
                .withColumn("en_az_bolu_en_cok", F.round(F.col("en_az") / F.col("en_cok"), 3))
                .withColumn("tur", F.when((F.col("dolu_dilim") < 12) | (F.col("en_az_bolu_en_cok") < 0.2), "periyodik susma")
                                    .otherwise("zamana yayılmış kayıp"))
                .orderBy(F.desc("kayip_orani")))
kucuk_csv(dilim, "toplu2_kayip_turu.csv")
s.append("\nToplu 2 · kaybın türü (kaybı %5'ten fazla sensörler; saatin 12 adet 5 dakikalık dilimi):")
s.append(f"   {'sensör':<11}{'model':<8}{'kayıp':>7}{'dolu dilim':>12}{'dolu dilimlerde en az ÷ en çok':>32}{'boş dilim':>13}   tür")
for r in dilim.collect():
    bos = "—" if r["bos_dilim"] is None else f"{r['bos_dilim'] * 5}–{r['bos_dilim'] * 5 + 4}. dk"
    s.append(f"   {r['sensor_id']:<11}{r['model']:<8}{'%' + tr(r['kayip_orani'] * 100, '.1f'):>7}{r['dolu_dilim']:>12}"
             f"{tr(r['en_az_bolu_en_cok'], '.3f'):>32}{bos:>13}   {r['tur']}")
tur_say = {r["tur"]: r["count"] for r in dilim.groupBy("tur").count().collect()}
for t_ad, n in tur_say.items():
    olcum("Z5", "toplu2_kayip_turu_" + ("periyodik" if t_ad.startswith("periyodik") else "yayilmis"), n, "sensör", 1, KOMUT,
          t_ad + " · kayıp > %5 olan sensörler · 5 dk dilim analizi")
olcum("Z5", "toplu2_beklenen_olcum", kayip_dag[2], "ölçüm/sensör", 1, KOMUT, "sensör başına ölçüm sayısının ortancası")
olcum("Z5", "toplu2_kayip_5ten_fazla_sensor", kayip_dag["k5"], "sensör", 1, KOMUT)
olcum("Z5", "toplu2_kayip_15ten_fazla_sensor", kayip_dag["k15"], "sensör", 1, KOMUT)

# ── 2. Planlar (explain formatted) ─────────────────────────────────────────────
plan2 = plan_metni(toplu2_sensor(temiz(), boyut))
plan1 = plan_metni(toplu1(temiz()))
kanit_yaz("explain-1.txt", "# Toplu 2 (sensör başına anomali ve kayıp, sensorler.csv join) — explain(mode='formatted')\n\n" + plan2)
kanit_yaz("explain-2.txt", "# Toplu 1 (bölge × saat ortalama sıcaklık) — explain(mode='formatted')\n\n" + plan1)
for ad, plan in [("Toplu 2 → kanit/explain-1.txt", plan2), ("Toplu 1 → kanit/explain-2.txt", plan1)]:
    s.append(f"\n{ad}: plan ağacı (aşağıdan yukarı okunur)")
    s += ["   " + x for x in plan.split("\n\n")[0].splitlines()[1:]]
    for x in plan.splitlines():
        if x.startswith(("PushedFilters", "PartitionFilters", "ReadSchema")):
            s.append("   " + re.sub(r"#\d+", "", x)[:140])

# ── 3. Performans kararı: broadcast join ve shuffle bölüm sayısı ──────────────
def tamam_asamalar():
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    return {(x["stageId"], x["attemptId"]): x for x in json.load(urllib.request.urlopen(url))}


def son_plan(df):
    """AQE'li planın yalnızca SON hâli (toString 'Initial Plan' bölümünü de yazar; o kısım atılır)."""
    return df._jdf.queryExecution().executedPlan().toString().split("== Initial Plan ==")[0]


if a.olc:
    # Karar: bölge × saat ortanca tablosunu (168 satır) join'de açıkça broadcast etmek (isaretle() böyle yapar).
    # Üç deneme aynı sorguyu kurar; yalnızca join stratejisini belirleyen şey değişir:
    #   A  ipucu yok, otomatik broadcast KAPALI (eşik -1)  → iki join de sort-merge
    #   B  ipucu yok, otomatik broadcast AÇIK (10 MB, kit/Spark varsayılanı) → Spark'ın kendi seçimi
    #   C  F.broadcast(ortanca) ipucu + otomatik AÇIK      → işte kullanılan hâl
    def kur(ipucu):
        tt = temiz()
        ort = (tt.filter(F.col("titresim") <= T_ESIK).groupBy("bolge", "saat_tr")
                 .agg(F.expr("percentile_approx(sicaklik, 0.5)").alias("bolge_saat_ortanca")))
        sensor = (tt.join(F.broadcast(ort) if ipucu else ort, ["bolge", "saat_tr"], "left")
                    .withColumn("anomali", (F.col("titresim") > T_ESIK) | (F.col("sicaklik") > F.col("bolge_saat_ortanca") + S_SAPMA))
                    .groupBy("sensor_id").agg(F.count("*").alias("olcum"), F.sum(F.col("anomali").cast("int")).alias("anomali")))
        return sensor.join(boyut, "sensor_id")

    DENEME = [("A", "ipucu yok · otomatik broadcast KAPALI", "-1", False),
              ("B", "ipucu yok · otomatik broadcast AÇIK (varsayılan)", "10485760", False),
              ("C", "broadcast(ortanca) ipucu · otomatik AÇIK", "10485760", True)]

    def calistir(esik, ipucu):
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
        once = set(tamam_asamalar())
        t0 = time.perf_counter()
        kur(ipucu).collect()
        sure = time.perf_counter() - t0
        yeni = [v for k, v in tamam_asamalar().items() if k not in once]
        return sure, sum(v.get("shuffleWriteBytes", 0) for v in yeni), sum(v.get("numCompleteTasks", 0) for v in yeni)

    for _, _, esik, ipucu in DENEME:                     # ısınma turu: ölçüme girmez
        calistir(esik, ipucu)
    kayit = {k: [] for k, *_ in DENEME}
    for _ in range(a.tekrar):                             # dönüşümlü: A B C A B C … (anlık yavaşlama tek denemeye binmesin)
        for k, _, esik, ipucu in DENEME:
            kayit[k].append(calistir(esik, ipucu))

    p = [f"Toplu 2 (olaylar ⋈ bölge×saat ortancası ⋈ sensorler.csv) · ısınma turu + {a.tekrar} tur, denemeler dönüşümlü",
         "süre = collect() dahil · shuffle = turun aşamalarının shuffle write toplamı (Spark REST API)\n"]
    for k, ad, esik, ipucu in DENEME:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
        son = kur(ipucu)
        son.collect()                                     # AQE'nin son planı ancak çalıştıktan sonra belli olur
        plan = son_plan(son)
        tur = re.findall(r"(BroadcastHashJoin|SortMergeJoin)[^\n]*?\b(Inner|LeftOuter|RightOuter|FullOuter)\b", plan)
        n_ex = len(re.findall(r"Exchange hashpartitioning", plan))
        sureler = [x[0] for x in kayit[k]]
        ort_sure, ortanca = sum(sureler) / len(sureler), sorted(sureler)[len(sureler) // 2]
        shuffle = sum(x[1] for x in kayit[k]) / len(kayit[k])
        gorev = sum(x[2] for x in kayit[k]) / len(kayit[k])
        p.append(f"   {k} · {ad:<48} ort. {tr(ort_sure, '.2f')} s · ortanca {tr(ortanca, '.2f')} s"
                 f"  ({' / '.join(tr(x, '.2f') for x in sureler)})")
        p.append(f"   {'':<52} join: {', '.join(a_ + ' ' + b_ for a_, b_ in tur)} · Exchange(hash): {n_ex}"
                 f" · shuffle {tr(shuffle / 2**20, '.1f')} MB/tur · görev {tr(gorev)}/tur")
        olcum("Z5", f"perf_{k}_ort_sure", ort_sure, "s", a.tekrar, KOMUT + " --olc",
              f"{ad} · " + " / ".join(f"{x:.2f}" for x in sureler))
        olcum("Z5", f"perf_{k}_ortanca_sure", ortanca, "s", a.tekrar, KOMUT + " --olc", ad)
        olcum("Z5", f"perf_{k}_shuffle", shuffle, "bayt/tur", a.tekrar, KOMUT + " --olc",
              f"{ad} · join {', '.join(a_ + ' ' + b_ for a_, b_ in tur)} · Exchange(hash) {n_ex}")
        olcum("Z5", f"perf_{k}_gorev", gorev, "görev/tur", a.tekrar, KOMUT + " --olc", ad)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
    kanit_yaz("performans-karari.txt", "\n".join(p))
    s += ["\nPerformans kararı:"] + p

metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("toplu-is.txt", metin))
if a.bekle:
    print(f"\nSpark UI açık: http://localhost:4040 — {a.bekle} s bekleniyor (Ctrl+C ile bitirin)")
    time.sleep(a.bekle)
spark.stop()
