# -*- coding: utf-8 -*-
"""ADIM 10 · Z7 tablo biçimi — Delta Lake: iki sürüm, zaman yolculuğu ve yarıda kesilen yazma.

    docker compose exec spark spark-submit is/t5_delta.py                    # 1) sürümler + zaman yolculuğu
    docker compose exec spark spark-submit is/t5_delta.py --hazirla          # 2) kesme deneyi: iki hedefi doldur
    docker compose exec spark spark-submit is/t5_delta.py --yaz delta        # 3) çalışırken Ctrl+C ile kesin
    docker compose exec spark spark-submit is/t5_delta.py --yaz parquet      # 4) çalışırken Ctrl+C ile kesin
    docker compose exec spark spark-submit is/t5_delta.py --kontrol          # 5) iki hedef bozuldu mu?

1) s3a://tablolar/iot/olaylar: sürüm 0 = temiz olayların son gün HARİÇ hepsi, sürüm 1 = son günün eklenmesi
   (append). DESCRIBE HISTORY ve versionAsOf 0 ile eski sürüm okunur.
2–5) Aynı temiz veri iki hedefe yazılır: Delta tablosu ve çıplak Parquet klasörü. Sonra ikisinin de üzerine
   "surum = 2" sütunlu yeni bir yazma (overwrite) başlatılır ve yarıda kesilir. Kontrol adımı iki hedefi okur:
   satır sayısı ve surum değerleri ilk hâlle aynı mı?
"""
import argparse, json, os, time
from pyspark.sql import functions as F
from ortak_toplu import ISLENMIS, TABLOLAR, KANIT, oturum, olc, s3_boyut, tr, mb, kanit_yaz, olcum

ap = argparse.ArgumentParser()
g = ap.add_mutually_exclusive_group()
g.add_argument("--hazirla", action="store_true")
g.add_argument("--yaz", choices=["delta", "parquet"])
g.add_argument("--kontrol", action="store_true")
a = ap.parse_args()
KOMUT = "spark-submit is/t5_delta.py"
OLAYLAR = f"{TABLOLAR}olaylar"
HEDEF = {"delta": f"{TABLOLAR}kesme_delta", "parquet": f"{ISLENMIS}kesme_parquet/"}
DURUM = os.path.join(KANIT, "t5-kesme-durum.json")          # hazırla adımının ölçtüğü ilk hâl
spark = oturum("t5-delta")
temiz = spark.read.parquet(f"{ISLENMIS}temiz/")


def oku(hedef):
    yol = HEDEF[hedef]
    return spark.read.format("delta").load(yol) if hedef == "delta" else spark.read.parquet(yol)


def yaz(df, hedef, kip="overwrite"):
    w = df.write.mode(kip).option("compression", "zstd").partitionBy("tarih")
    return w.format("delta").save(HEDEF[hedef]) if hedef == "delta" else w.parquet(HEDEF[hedef])


if a.hazirla:
    s, durum = [], {}
    for hedef in ["delta", "parquet"]:
        _, t_yaz, _ = olc(lambda: yaz(temiz.withColumn("surum", F.lit(1)), hedef))
        df = oku(hedef)
        durum[hedef] = {"satir": df.count(), "yazma_s": t_yaz,
                        "surumler": sorted(r[0] for r in df.select("surum").distinct().collect())}
        s.append(f"{hedef:<8} ilk hâl: {tr(durum[hedef]['satir'])} satır · surum {durum[hedef]['surumler']}"
                 f" · tam yazma {tr(t_yaz, '.1f')} s")
        olcum("Z7", f"kesme_{hedef}_tam_yazma_suresi", t_yaz, "s", 1, KOMUT + " --hazirla",
              "kesme zamanını seçmek için: işi bu sürenin yaklaşık yarısında kesin")
    with open(DURUM, "w", encoding="utf-8") as f:
        json.dump(durum, f)
    metin = "\n".join(s)

elif a.yaz:
    print(f"→ {HEDEF[a.yaz]} üzerine surum=2 yazılıyor (overwrite). Şimdi Ctrl+C ile kesin.", flush=True)
    t0 = time.time()
    yaz(temiz.withColumn("surum", F.lit(2)), a.yaz)
    metin = f"{a.yaz}: yazma kesilmedi, {tr(time.time() - t0, '.1f')} s'de bitti — deneyi daha erken keserek tekrarlayın"

elif a.kontrol:
    with open(DURUM, encoding="utf-8") as f:
        durum = json.load(f)
    s = [f"{'hedef':<8}{'ilk hâl':>12}{'kesmeden sonra':>16}   surum değerleri · durum"]
    for hedef in ["delta", "parquet"]:
        try:
            df = oku(hedef)
            n = df.count()
            surum = sorted(r[0] for r in df.select("surum").distinct().collect())
            bozuk = n != durum[hedef]["satir"] or surum != durum[hedef]["surumler"]
            hal = "BOZULDU" if bozuk else "sağlam (ilk hâliyle aynı)"
            olcum("Z7", f"kesme_{hedef}_sonra_satir", n, "satır", 1, KOMUT + " --kontrol",
                  f"ilk hâl {durum[hedef]['satir']} · surum {surum}")
        except Exception as e:                              # klasör boş ya da okunamıyor
            n, surum, hal = 0, [], "OKUNAMIYOR: " + str(e).splitlines()[0][:120]
            olcum("Z7", f"kesme_{hedef}_sonra_satir", 0, "satır", 1, KOMUT + " --kontrol", hal)
        s.append(f"{hedef:<8}{tr(durum[hedef]['satir']):>12}{tr(n):>16}   {surum} · {hal}")
    n_pq, b_pq = s3_boyut(spark, HEDEF["parquet"])
    s.append(f"\nParquet klasöründe şu an {n_pq} veri dosyası ({mb(b_pq)}); _SUCCESS işareti "
             f"{'var' if spark._jvm.org.apache.hadoop.fs.Path(HEDEF['parquet'] + '_SUCCESS').getFileSystem(spark._jsc.hadoopConfiguration()).exists(spark._jvm.org.apache.hadoop.fs.Path(HEDEF['parquet'] + '_SUCCESS')) else 'YOK'}")
    s.append("\nDelta geçmişi (kesme_delta):")
    for r in spark.sql(f"DESCRIBE HISTORY delta.`{HEDEF['delta']}`").select("version", "timestamp", "operation").collect():
        s.append(f"   sürüm {r['version']} · {r['timestamp']} · {r['operation']}")
    metin = "\n".join(s)
    kanit_yaz("t5-kesme-kontrol.txt", metin)

else:
    gunler = sorted(r[0] for r in temiz.select("tarih").distinct().collect())
    son = gunler[-1]
    _, t0_, _ = olc(lambda: temiz.filter(F.col("tarih") < F.lit(son)).write.format("delta").mode("overwrite")
                                 .option("compression", "zstd").partitionBy("tarih").save(OLAYLAR))
    _, t1_, _ = olc(lambda: temiz.filter(F.col("tarih") == F.lit(son)).write.format("delta").mode("append")
                                 .option("compression", "zstd").partitionBy("tarih").save(OLAYLAR))
    gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{OLAYLAR}`").select("version", "timestamp", "operation",
                                                                      "operationMetrics").orderBy("version").collect()
    son_surum = gecmis[-1]["version"]
    n_simdi = spark.read.format("delta").load(OLAYLAR).count()
    eski = spark.read.format("delta").option("versionAsOf", son_surum - 1).load(OLAYLAR)
    n_eski = eski.count()
    son_gun_eski = eski.filter(F.col("tarih") == F.lit(son)).count()
    s = [f"tablo: {OLAYLAR} · son gün: {son}", "\nDESCRIBE HISTORY:"]
    for r in gecmis:
        m = r["operationMetrics"] or {}
        s.append(f"   sürüm {r['version']} · {r['timestamp']} · {r['operation']:<6} · "
                 f"eklenen dosya {m.get('numFiles', '?')} · satır {m.get('numOutputRows', '?')}")
    s.append(f"\nşimdiki sürüm ({son_surum}): {tr(n_simdi)} satır")
    s.append(f"versionAsOf {son_surum - 1}: {tr(n_eski)} satır · içinde son günün satırı: {tr(son_gun_eski)}")
    s.append(f"yazma süreleri: sürüm {son_surum - 1} (overwrite) {tr(t0_, '.1f')} s · sürüm {son_surum} (append) {tr(t1_, '.1f')} s")
    olcum("Z7", "delta_simdiki_satir", n_simdi, "satır", 1, KOMUT, f"sürüm {son_surum}")
    olcum("Z7", "delta_onceki_surum_satir", n_eski, "satır", 1, KOMUT, f"versionAsOf {son_surum - 1}")
    olcum("Z7", "delta_onceki_surumde_son_gun", son_gun_eski, "satır", 1, KOMUT, f"tarih={son}")
    metin = "\n".join(s)
    kanit_yaz("t5-delta.txt", metin)

print(metin)
spark.stop()
