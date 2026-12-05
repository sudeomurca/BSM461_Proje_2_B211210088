# -*- coding: utf-8 -*-
"""ADIM 6 · Z2 dosya biçimi — JSON ↔ Parquet ve üç sıkıştırma kodeki.

    docker compose exec spark spark-submit is/t1_bicim.py          # önce toplu veri üretilmiş olmalı

Ölçülenler (hepsi kanit/olcumler-sude.csv ve kanit/t1-bicim.txt'ye yazılır):
  1) şema çıkarımı ↔ elle verilen şema: DataFrame'i kurma süresi
  2) ham JSON'un dosya sayısı, toplam boyutu ve olay başına ortalama bayt (Z1 hesabının girdisi)
  3) aynı ham veri üç kodekle Parquet (snappy · zstd · gzip): dosya sayısı, boyut, yazma süresi, okuma süresi
  4) aynı sorgu (bölgeye göre ortalama sıcaklık) JSON'da ve Parquet'te — 5 kez, ortalama
Sürelerden önce bir ısınma turu çalışır (ölçüme girmez): yoksa ilk ölçülen kodek JVM'in ilk çalışma maliyetini öder.
Bu adımda veri temizlenmez; yalnızca biçim değişir (temizleme: t4_kirli.py).
"""
from pyspark.sql import functions as F
from ortak_toplu import (HAM, ISLENMIS, SEMA, oturum, ham_oku, olc, s3_boyut, tr, mb, kanit_yaz, olcum)

KOMUT = "spark-submit is/t1_bicim.py"
TEKRAR = 5
spark = oturum("t1-bicim")
s = []

# 1) şema
_, t_cikar, _ = olc(lambda: spark.read.json(HAM).schema)
_, t_elle, _ = olc(lambda: spark.read.schema(SEMA).json(HAM).schema)
s.append(f"şema çıkarımı: {tr(t_cikar, '.2f')} s  ↔  şema elle: {tr(t_elle, '.2f')} s")
olcum("Z2", "sema_cikarimi_suresi", t_cikar, "s", 1, KOMUT, "spark.read.json(HAM).schema — bütün JSON bir kez okunur")
olcum("Z2", "sema_elle_suresi", t_elle, "s", 1, KOMUT, "spark.read.schema(SEMA).json(HAM).schema")

# 2) ham JSON
ham = ham_oku(spark).drop("tarih")
n_satir = ham.count()
n_json, b_json = s3_boyut(spark, HAM)
s.append(f"\nham JSON: {tr(n_satir)} satır · {n_json} dosya · {mb(b_json)} · olay başına {tr(b_json / n_satir, '.1f')} bayt")
olcum("Z2", "ham_json_satir", n_satir, "satır", 1, KOMUT, "tekrarlar ve kirli kayıtlar dahil")
olcum("Z2", "ham_json_dosya", n_json, "dosya", 1, KOMUT)
olcum("Z2", "ham_json_boyut", b_json, "bayt", 1, KOMUT)
olcum("Z1", "olay_basina_bayt_json", b_json / n_satir, "bayt/olay", 1, KOMUT, "ham JSON toplam bayt ÷ satır (satır sonu dahil)")

# 3) kodekler
sorgu = lambda df: df.groupBy("bolge").agg(F.avg("sicaklik")).collect()
# Isınma turu (ölçüme girmez): JVM'in ilk yazma/okuma maliyeti sıradaki ilk kodekin süresine binmesin
ham.write.mode("overwrite").parquet(f"{ISLENMIS}bicim/isinma/")
sorgu(spark.read.parquet(f"{ISLENMIS}bicim/isinma/"))
sonuc = {}
s.append(f"\n{'biçim':<16}{'dosya':>7}{'boyut':>12}{'JSON ÷':>9}{'yazma':>10}{'sorgu (ort.)':>14}")
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"{ISLENMIS}bicim/kodek={kodek}/"
    _, t_yaz, _ = olc(lambda: ham.write.mode("overwrite").option("compression", kodek).parquet(yol))
    n, b = s3_boyut(spark, yol)
    _, t_oku, tum = olc(lambda: sorgu(spark.read.parquet(yol)), TEKRAR)
    sonuc[kodek] = (n, b, t_yaz, t_oku)
    s.append(f"{'Parquet ' + kodek:<16}{n:>7}{mb(b):>12}{tr(b_json / b, '.1f'):>9}{tr(t_yaz, '.1f') + ' s':>10}"
             f"{tr(t_oku, '.2f') + ' s':>14}   ({', '.join(tr(x, '.2f') for x in tum)})")
    olcum("Z2", f"parquet_{kodek}_boyut", b, "bayt", 1, KOMUT, f"{n} dosya · ham veri, temizlenmemiş")
    olcum("Z2", f"parquet_{kodek}_yazma_suresi", t_yaz, "s", 1, KOMUT)
    olcum("Z2", f"parquet_{kodek}_sorgu_suresi", t_oku, "s", TEKRAR, KOMUT,
          "bölgeye göre ortalama sıcaklık · ortalama · " + " / ".join(f"{x:.2f}" for x in tum))

# 4) aynı sorgu JSON'da
_, t_json, tum = olc(lambda: sorgu(spark.read.schema(SEMA).json(HAM)), TEKRAR)
t_snappy = sonuc["snappy"][3]
s.append(f"\n{'JSON (ham)':<16}{n_json:>7}{mb(b_json):>12}{'1,0':>9}{'—':>10}{tr(t_json, '.2f') + ' s':>14}"
         f"   ({', '.join(tr(x, '.2f') for x in tum)})")
s.append(f"\naynı sorgu: JSON {tr(t_json, '.2f')} s ↔ Parquet snappy {tr(t_snappy, '.2f')} s → {tr(t_json / t_snappy, '.1f')} kat")
olcum("Z2", "json_sorgu_suresi", t_json, "s", TEKRAR, KOMUT,
      "bölgeye göre ortalama sıcaklık · şema elle · ortalama · " + " / ".join(f"{x:.2f}" for x in tum))

metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("t1-bicim.txt", metin))
spark.stop()
