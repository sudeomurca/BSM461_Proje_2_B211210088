# -*- coding: utf-8 -*-
"""ADIM 7 · Z3 bölümleme (toplu tarafı) — aday anahtarlar, sıcak nokta, tuzlama ve tekrar eden olaylar.

    docker compose exec spark spark-submit is/t3_sicak.py          # önce t1_bicim.py

Aday anahtarlar: sensor_id · bolge · tarih · saat (Türkiye saati). Her biri için:
  • farklı değer sayısı · en büyük tek değerin toplamdaki payı
  • hash(anahtar) mod 8 ile 8 bölüme dağıtınca en dolu bölüm ÷ ortalama (1,00 = kusursuz denge)
En dengesiz aday için tuzlama (anahtar + 0…7) önce/sonra ölçülür.
Ayrıca: bire bir aynı satır kaç kez tekrar ediyor ve tekrarlar bir toplulaştırmanın sonucunu ne kadar değiştiriyor (H3 idempotentlik).
Not: Kafka konusunun bölüm anahtarı (akış tarafı) 02 numaralı hattın işidir; buradaki ölçüm aynı aday için bir girdidir.
"""
from pyspark.sql import functions as F
from ortak_toplu import ALANLAR, ISLENMIS, oturum, tr, kanit_yaz, olcum

KOMUT = "spark-submit is/t3_sicak.py"
K = 8
spark = oturum("t3-sicak")
z = F.to_timestamp("olay_zamani")
df = (spark.read.parquet(f"{ISLENMIS}bicim/kodek=zstd/")
           .withColumn("tarih", F.to_date(z))
           .withColumn("saat", F.hour(F.from_utc_timestamp(z, "Europe/Istanbul"))))
df.cache()
N = df.count()


def denge(d, sutun):
    b = d.groupBy(F.pmod(F.hash(sutun), F.lit(K)).alias("b")).count().agg(F.max("count"), F.avg("count")).first()
    return b[0] / b[1]


s = [f"{tr(N)} satır (temizlenmemiş) · {K} bölüm\n",
     f"{'anahtar':<11}{'farklı değer':>13}   {'en büyük değer':<16}{'payı':>8}{'en dolu ÷ ort.':>17}"]
oran = {}
for anahtar in ["sensor_id", "bolge", "tarih", "saat"]:
    sayim = df.groupBy(anahtar).count()
    farkli = sayim.count()
    ust = sayim.orderBy(F.desc("count")).first()
    oran[anahtar] = denge(df, anahtar)
    pay = ust["count"] / N
    s.append(f"{anahtar:<11}{tr(farkli):>13}   {str(ust[anahtar]):<16}{'%' + tr(pay * 100, '.2f'):>8}{tr(oran[anahtar], '.2f'):>17}")
    olcum("Z3", f"anahtar_{anahtar}_farkli_deger", farkli, "değer", 1, KOMUT)
    olcum("Z3", f"anahtar_{anahtar}_en_buyuk_pay", pay * 100, "%", 1, KOMUT, f"en büyük değer: {ust[anahtar]}")
    olcum("Z3", f"anahtar_{anahtar}_endolu_bolu_ort", oran[anahtar], "oran", 1, KOMUT, f"hash mod {K}")

# sensör başına ölçüm sayısının dağılımı: tek bir sensör yükün çoğunu taşıyor mu? (boş sensor_id ayrı)
dag = (df.filter(F.col("sensor_id").isNotNull()).groupBy("sensor_id").count()
         .agg(F.min("count"), F.expr("percentile_approx(count, 0.5)"), F.max("count"), F.count("*")).first())
n_bos = df.filter(F.col("sensor_id").isNull()).count()
s.append(f"\nsensör başına satır ({dag[3]} sensör): en az {tr(dag[0])} · ortanca {tr(dag[1])} · en çok {tr(dag[2])}"
         f" · en çok ÷ ortanca {tr(dag[2] / dag[1], '.3f')} · sensor_id boş: {tr(n_bos)} satır")
olcum("Z3", "sensor_basina_satir_min", dag[0], "satır", 1, KOMUT, "boş sensor_id hariç")
olcum("Z3", "sensor_basina_satir_ortanca", dag[1], "satır", 1, KOMUT, "boş sensor_id hariç")
olcum("Z3", "sensor_basina_satir_max", dag[2], "satır", 1, KOMUT, "boş sensor_id hariç")
olcum("Z3", "sensor_id_bos_satir", n_bos, "satır", 1, KOMUT)

# Dengesizliğin kaynağı ya sıcak bir değer (tuzlama çözer) ya da az sayıda farklı değerin 8 bölüme hash
# çakışmasıyla dağılmasıdır (bileşik anahtar çözer). En dengesiz aday için ikisi de denenir.
kotu = max(oran, key=oran.get)
sicak = df.groupBy(kotu).count().orderBy(F.desc("count")).first()[kotu]
tuzlu = df.withColumn("anahtar_tuzlu", F.when(F.col(kotu) == F.lit(sicak),
                                              F.concat(F.col(kotu).cast("string"), F.lit("#"),
                                                       (F.rand(461) * K).cast("int").cast("string")))
                                        .otherwise(F.col(kotu).cast("string")))
sonra_tuz = denge(tuzlu, "anahtar_tuzlu")
s.append(f"\nen dengesiz aday '{kotu}' ({tr(oran[kotu], '.2f')}):")
s.append(f"   tuzlama  : en büyük değer {sicak} → {sicak}#0 … #{K - 1} · en dolu ÷ ortalama {tr(sonra_tuz, '.2f')}")
olcum("Z3", "tuzlama_once", oran[kotu], "oran", 1, KOMUT, f"anahtar {kotu} · hash mod {K}")
olcum("Z3", "tuzlama_sonra", sonra_tuz, "oran", 1, KOMUT, f"anahtar {kotu} · en büyük değer {K} parçaya")
for ek in ["tarih", "sensor_id"]:
    if ek == kotu:
        continue
    bilesik = df.withColumn("anahtar_bilesik", F.concat_ws("|", F.col(kotu).cast("string"), F.col(ek).cast("string")))
    farkli = bilesik.select("anahtar_bilesik").distinct().count()
    b = denge(bilesik, "anahtar_bilesik")
    s.append(f"   bileşik  : ({kotu}, {ek}) · {tr(farkli)} farklı değer · en dolu ÷ ortalama {tr(b, '.2f')}")
    olcum("Z3", f"bilesik_{kotu}_{ek}", b, "oran", 1, KOMUT, f"{farkli} farklı değer · hash mod {K}")

# tekrar eden olaylar ve sonuca etkisi
tekil = df.dropDuplicates(ALANLAR)
n_tekil = tekil.count()
fazla = N - n_tekil
s.append(f"\nbire bir aynı satır: {tr(fazla)} fazladan kopya (%{tr(fazla / N * 100, '.3f')})")
olcum("Z3", "tekrar_eden_satir", fazla, "satır", 1, KOMUT, "bütün alanları aynı olan satırların fazladan kopyası")
etki = (df.groupBy("sensor_id").count().withColumnRenamed("count", "ham")
          .join(tekil.groupBy("sensor_id").count().withColumnRenamed("count", "tekil"), "sensor_id", "full")
          .withColumn("fark", F.col("ham") - F.col("tekil")))
e = etki.agg(F.sum(F.when(F.col("fark") > 0, 1).otherwise(0)), F.max("fark")).first()
s.append(f"sensör başına ölçüm sayısı: tekilleştirmeden önce/sonra farklı çıkan sensör {e[0]} · en büyük fark {e[1]} satır")
olcum("Z3", "tekrar_etkilenen_sensor", e[0], "sensör", 1, KOMUT, "sensör başına sayım tekilleştirmeyle değişen sensör sayısı")
olcum("Z3", "tekrar_en_buyuk_sayim_farki", e[1], "satır", 1, KOMUT)

metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("t3-sicak.txt", metin))
spark.stop()
