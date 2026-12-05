# -*- coding: utf-8 -*-
"""ADIM 6.5 ve 8.5 · Z10 kirli veri — kusurları say, kararı uygula, temiz ve karantina tablolarını yaz.

    docker compose exec spark spark-submit is/t4_kirli.py          # önce toplu veri üretilmiş olmalı

Sayım ham METİN üzerinden yapılır: JSON okunduktan sonra "alan hiç yok" ile "alan var ama null" ayırt edilemez.
Kararlar (gerekçe: rapor/05-depolama.md ve rapor/10-kirli-veri.md):
  • bire bir aynı satır            → fazladan kopya atılır (aynı ölçüm iki kez yazılmış)
  • sensor_id eksik / boş           → karantina (ölçüm hiçbir sensöre bağlanamaz)
  • bolge eksik / boş               → düzeltilir: sensorler.csv'deki bölge yazılır (sensör → bölge sabit)
  • sicaklik / nem / titresim boş   → satır tutulur, değer boş kalır (sayım sorularında gerekli; ortalamaya girmez)
Çıktı: s3a://islenmis/iot/temiz/ (tarih=…/, her gün tek dosya, zstd) · s3a://islenmis/iot/karantina/
Betik iki kez çalıştırılırsa aynı sonucu verir (overwrite + bütün alanlara göre tekilleştirme).
"""
from pyspark.sql import functions as F
from ortak_toplu import (ALANLAR, HAM, ISLENMIS, oturum, ham_oku, sensorler, s3_boyut, tr, mb, kanit_yaz, olcum)

KOMUT = "spark-submit is/t4_kirli.py"
spark = oturum("t4-kirli")

# ── 1. ham metin üzerinde sayım ────────────────────────────────────────────────
# Ham metin belleğe alınmaz (kitte sürücü belleği 1 GB): bütün alan sayımları TEK geçişte yapılır.
metin = spark.read.text(HAM).select("value").filter(F.length(F.trim("value")) > 0)
sayac, kusurlu_kosul = [F.count("*").alias("N")], F.lit(False)
for alan in ALANLAR:
    var = F.col("value").contains(f'"{alan}":')
    bos = F.col("value").contains(f'"{alan}": null')
    sayac += [F.sum(F.when(~var, 1).otherwise(0)).alias(f"{alan}_eksik"),
              F.sum(F.when(bos, 1).otherwise(0)).alias(f"{alan}_bos")]
    kusurlu_kosul = kusurlu_kosul | ~var | bos
sayac.append(F.sum(F.when(kusurlu_kosul, 1).otherwise(0)).alias("kusurlu"))
r = metin.agg(*sayac).first()
N = r["N"]
s = [f"ham satır: {tr(N)}\n", f"{'alan':<13}{'eksik (alan yok)':>18}{'boş (null)':>13}{'toplam':>10}{'oran':>10}"]
for alan in ALANLAR:
    eksik, bos_n = r[f"{alan}_eksik"] or 0, r[f"{alan}_bos"] or 0
    s.append(f"{alan:<13}{tr(eksik):>18}{tr(bos_n):>13}{tr(eksik + bos_n):>10}{'%' + tr((eksik + bos_n) / N * 100, '.3f'):>10}")
    olcum("Z10", f"kirli_{alan}_eksik", eksik, "satır", 1, KOMUT, "JSON'da alan hiç yok")
    olcum("Z10", f"kirli_{alan}_bos", bos_n, "satır", 1, KOMUT, "alan var, değeri null")
n_kusurlu = r["kusurlu"]
# Bire bir aynı satır: satırın kendisi yerine 32 karakterlik md5 özeti tekilleştirilir (bellek ~4 kat az).
n_farkli = metin.select(F.md5("value").alias("h")).distinct().count()
tekrar = N - n_farkli
s.append(f"\nen az bir kusurlu alanı olan satır: {tr(n_kusurlu)} (%{tr(n_kusurlu / N * 100, '.3f')})")
s.append(f"bire bir aynı satırın fazladan kopyası: {tr(tekrar)} (%{tr(tekrar / N * 100, '.3f')})")
olcum("Z10", "kirli_satir_toplam", n_kusurlu, "satır", 1, KOMUT, "en az bir alanı eksik ya da null")
olcum("Z10", "tekrar_fazladan_kopya", tekrar, "satır", 1, KOMUT, "ham metinde bire bir aynı satır (md5 özetiyle)")

# ── 2. karar: tekilleştir · bölgeyi düzelt · sensörsüzü karantinaya al ─────────
ham = ham_oku(spark).drop("tarih")
tekil = ham.dropDuplicates(ALANLAR)
boyut = F.broadcast(sensorler(spark).select("sensor_id", F.col("bolge").alias("bolge_boyut")))
birlesik = tekil.join(boyut, "sensor_id", "left")
uyumsuz = birlesik.filter(F.col("bolge").isNotNull() & F.col("bolge_boyut").isNotNull()
                          & (F.col("bolge") != F.col("bolge_boyut"))).count()
bilinmeyen = birlesik.filter(F.col("sensor_id").isNotNull() & F.col("bolge_boyut").isNull()).count()
duzeltilen = birlesik.filter(F.col("bolge").isNull() & F.col("bolge_boyut").isNotNull()).count()
s.append(f"\nolaydaki bölge ↔ sensorler.csv bölgesi uyuşmayan satır: {tr(uyumsuz)} · sensorler.csv'de olmayan sensör: {tr(bilinmeyen)}")
olcum("Z10", "bolge_boyut_uyumsuz", uyumsuz, "satır", 1, KOMUT, "bölge dolu ama sensorler.csv'dekinden farklı")
olcum("Z10", "sensor_boyutta_yok", bilinmeyen, "satır", 1, KOMUT)

z = F.to_timestamp("olay_zamani")
hazir = (birlesik.withColumn("bolge", F.coalesce("bolge", "bolge_boyut")).drop("bolge_boyut")
                 .withColumn("olay_zamani", z)
                 .withColumn("tarih", F.to_date(z))
                 .withColumn("saat_tr", F.hour(F.from_utc_timestamp(z, "Europe/Istanbul"))))
karantina = hazir.filter(F.col("sensor_id").isNull() | F.col("olay_zamani").isNull())
temiz = hazir.filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())

TEMIZ, KARANTINA = f"{ISLENMIS}temiz/", f"{ISLENMIS}karantina/"
(temiz.repartition("tarih").write.mode("overwrite").option("compression", "zstd")
      .partitionBy("tarih").parquet(TEMIZ))
karantina.write.mode("overwrite").option("compression", "zstd").parquet(KARANTINA)

t = spark.read.parquet(TEMIZ)
n_temiz, n_kar = t.count(), spark.read.parquet(KARANTINA).count()
olcum_bos = t.filter(F.col("sicaklik").isNull() | F.col("nem").isNull() | F.col("titresim").isNull()).count()
nt, bt = s3_boyut(spark, TEMIZ)
s.append(f"\n{'kusur':<34}{'satır':>9}   karar")
s.append(f"{'bire bir aynı satır (fazla kopya)':<34}{tr(N - tekil.count()):>9}   at")
s.append(f"{'sensor_id eksik/boş':<34}{tr(n_kar):>9}   karantina")
s.append(f"{'bolge eksik/boş':<34}{tr(duzeltilen):>9}   düzelt (sensorler.csv)")
s.append(f"{'ölçüm alanı boş (temizde kalan)':<34}{tr(olcum_bos):>9}   tut, değer boş")
s.append(f"\ntemiz tablo : {tr(n_temiz)} satır · {nt} dosya · {mb(bt)} → {TEMIZ}")
s.append(f"karantina   : {tr(n_kar)} satır → {KARANTINA}")
olcum("Z10", "karar_atilan_kopya", N - tekil.count(), "satır", 1, KOMUT, "dropDuplicates(bütün alanlar)")
olcum("Z10", "karar_karantina", n_kar, "satır", 1, KOMUT, "sensor_id yok")
olcum("Z10", "karar_bolge_duzeltilen", duzeltilen, "satır", 1, KOMUT, "bolge sensorler.csv'den")
olcum("Z10", "karar_olcum_bos_tutulan", olcum_bos, "satır", 1, KOMUT, "sicaklik/nem/titresim'den en az biri boş")
olcum("Z10", "temiz_satir", n_temiz, "satır", 1, KOMUT)
olcum("Z4", "temiz_dosya", nt, "dosya", 1, KOMUT, "tarih=…/ + repartition(tarih) · zstd")
olcum("Z4", "temiz_boyut", bt, "bayt", 1, KOMUT)

metin_cikti = "\n".join(s)
print(metin_cikti)
print("\n→ " + kanit_yaz("t4-kirli.txt", metin_cikti))
spark.stop()
