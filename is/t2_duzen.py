# -*- coding: utf-8 -*-
"""ADIM 6.4 · Z4 nesne deposu ve dosya düzeni — bölümleme ve küçük dosya sorunu.

    docker compose exec spark spark-submit is/t2_duzen.py          # önce t1_bicim.py

Aynı veri (t1'in zstd Parquet'i, temizlenmemiş) dört düzende yazılır ve "tek bir günün" sorgusu hepsinde çalışır:
  (a) bölümsüz
  (b) tarih=…/             — partitionBy("tarih"), olduğu gibi (her görev her güne dosya açar)
  (c) tarih=…/ + repartition("tarih")   — her gün tek dosya
  (d) tarih=…/bolge=…/      — iki düzeyli bölüm: klasör ve dosya sayısı patlar mı?
Ölçülen: dosya sayısı, ortalama dosya boyutu, klasör listeleme süresi, tek gün sorgusunun okuduğu dosya/bayt,
süresi (5 kez ortalama, önce ölçüme girmeyen bir ısınma turu) ve planda PartitionFilters.
"""
import re
from pyspark.sql import functions as F
from ortak_toplu import ISLENMIS, oturum, olc, s3_boyut, tr, mb, kanit_yaz, olcum, son_tarama

KOMUT = "spark-submit is/t2_duzen.py"
TEKRAR = 5
spark = oturum("t2-duzen")
kaynak = (spark.read.parquet(f"{ISLENMIS}bicim/kodek=zstd/")
               .withColumn("tarih", F.to_date(F.to_timestamp("olay_zamani"))))
gunler = sorted(r["tarih"] for r in kaynak.select("tarih").distinct().collect() if r["tarih"] is not None)
GUN = str(gunler[len(gunler) // 2])                 # ortadaki gün: her çalıştırmada aynı veri için aynı gün
yaz = lambda df: df.write.mode("overwrite").option("compression", "zstd")
DUZEN = {
    "(a) bölümsüz":                (f"{ISLENMIS}duzen=a/", lambda: yaz(kaynak).parquet(f"{ISLENMIS}duzen=a/")),
    "(b) tarih=…/":                (f"{ISLENMIS}duzen=b/", lambda: yaz(kaynak).partitionBy("tarih").parquet(f"{ISLENMIS}duzen=b/")),
    "(c) tarih=…/ + repartition":  (f"{ISLENMIS}duzen=c/", lambda: yaz(kaynak.repartition("tarih")).partitionBy("tarih").parquet(f"{ISLENMIS}duzen=c/")),
    "(d) tarih=…/bolge=…/":        (f"{ISLENMIS}duzen=d/", lambda: yaz(kaynak).partitionBy("tarih", "bolge").parquet(f"{ISLENMIS}duzen=d/")),
}


def listele(yol):
    """Önekin altındaki bütün nesneleri listeler (S3'te klasör yok: önek taraması)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    it = p.getFileSystem(spark._jsc.hadoopConfiguration()).listFiles(p, True)
    n = 0
    while it.hasNext():
        it.next()
        n += 1
    return n


kaynak.filter(F.col("tarih") == GUN).groupBy("sensor_id").count().collect()   # ısınma turu, ölçüme girmez
s = [f"tek gün sorgusu: tarih = {GUN} için sensör başına ölçüm sayısı · {TEKRAR} kez ortalama\n",
     f"{'düzen':<30}{'dosya':>7}{'ort. dosya':>12}{'listeleme':>11}   tek gün: okunan dosya · bayt · süre (ort.)"]
for ad, (yol, yazici) in DUZEN.items():
    _, t_yaz, _ = olc(yazici)
    n, b = s3_boyut(spark, yol)
    _, t_liste, _ = olc(lambda: listele(yol), TEKRAR)

    def kur(yol=yol):
        t = spark.read.parquet(yol)
        if "tarih" not in t.columns:
            t = t.withColumn("tarih", F.to_date(F.to_timestamp("olay_zamani")))
        return t.filter(F.col("tarih") == GUN).groupBy("sensor_id").count()

    _, t_sorgu, tum = olc(lambda: kur().collect(), TEKRAR)
    n_oku, b_oku = son_tarama(spark)
    plan = kur()._jdf.queryExecution().executedPlan().toString()
    pf = re.search(r"PartitionFilters: \[([^\]]*)\]", plan)
    filtre = re.sub(r"#\d+", "", pf.group(1)) if pf and pf.group(1) else "—"
    s.append(f"{ad:<30}{n:>7}{mb(b / n if n else 0):>12}{tr(t_liste, '.2f') + ' s':>11}   "
             f"{n_oku:>4} dosya · {mb(b_oku):>9} · {tr(t_sorgu, '.2f')} s   PartitionFilters: [{filtre[:70]}]")
    kisa = ad.split(")")[0].strip("(")
    olcum("Z4", f"duzen_{kisa}_dosya", n, "dosya", 1, KOMUT, ad)
    olcum("Z4", f"duzen_{kisa}_ort_dosya", b / n if n else 0, "bayt", 1, KOMUT, ad)
    olcum("Z4", f"duzen_{kisa}_yazma_suresi", t_yaz, "s", 1, KOMUT, ad)
    olcum("Z4", f"duzen_{kisa}_listeleme_suresi", t_liste, "s", TEKRAR, KOMUT, ad + " · listFiles(recursive) · ortalama")
    olcum("Z4", f"duzen_{kisa}_tekgun_okunan_dosya", n_oku, "dosya", 1, KOMUT, ad + f" · tarih={GUN}")
    olcum("Z4", f"duzen_{kisa}_tekgun_okunan_bayt", b_oku, "bayt", 1, KOMUT, ad + f" · tarih={GUN}")
    olcum("Z4", f"duzen_{kisa}_tekgun_sorgu_suresi", t_sorgu, "s", TEKRAR, KOMUT,
          ad + " · ortalama · " + " / ".join(f"{x:.2f}" for x in tum))

metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("t2-duzen.txt", metin))
spark.stop()
