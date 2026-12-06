# 6. Bölümleme, çoğaltma, tutarlılık (Z3) — toplu tarafı

> Bu parça Z3'ün toplu verideki ölçümlerini içerir: aday anahtarlar, sıcak nokta, bileşik anahtar ve tekrar eden
> olaylar. Kafka konusunun bölüm anahtarı, çoğaltma düzeni ve CAP/PACELC akış hattı parçasında (02) yazılır; iki parça
> birleşince 6. bölüm tamamlanır.

Ölçüm: `is/t3_sicak.py`, temizlenmemiş 3.000.000 satır, 8 bölüm (kitte `spark.sql.shuffle.partitions = 8`).
Sayılar `kanit/t3-sicak.txt` ve `kanit/olcumler-sude.csv` dosyalarından.

## 6.1 Aday anahtarlar ve sıcak nokta

Her aday için iki sayı ölçtük: en büyük tek değerin toplamdaki payı ve `hash(anahtar) mod 8` ile 8 bölüme dağıtınca en
dolu bölümün ortalamaya oranı (1,00 = kusursuz denge; H03 ders notu §3).

*Tablo 6.1 — Aday bölüm anahtarları (8 bölüm)*

| Anahtar | Farklı değer | En büyük değer | Payı | En dolu ÷ ortalama |
|---|---|---|---|---|
| `sensor_id` | 201 (200 sensör + boş) | sensor-079 | %0,52 | 1,32 |
| `bolge` | 8 (7 bölge + boş) | Akdeniz | %14,50 | 2,14 |
| `tarih` | 14 | 2026-12-04 | %7,14 | 2,00 |
| `saat` (Türkiye saati) | 24 | 01 | %4,18 | 1,46 |

**Verimizde sıcak anahtar yok.** En çok ölçüm gönderen sensörün payı %0,52 (200 sensörde eşit pay %0,50 olurdu).
Sensör başına satır sayısı en çok 15.620, ortanca 15.202: en çok ÷ ortanca = **1,027**. En az 9.630 satır gönderen
sensör ise fazla değil eksik gönderiyor (veri kaybı, 7. bölüm Toplu 2). `bolge` ve `tarih`'te de en büyük değerin payı
eşit paya çok yakın (%14,50 ↔ 1/7 = %14,3; %7,14 ↔ 1/14 = %7,14).

**O hâlde 2,14 ve 2,00 nereden geliyor?** Dengesizlik sıcak bir değerden değil, **az sayıda farklı değerin 8 bölüme
hash çakışmasıyla dağılmasından** geliyor: 8 bölge değeri 8 bölüme düşerken bazı bölümlere iki değer, bazılarına
hiç değer düşmüyor. Bu iki durumun çözümü farklıdır, ikisini de ölçtük:

*Tablo 6.2 — En dengesiz aday (`bolge`, 2,14) için iki çözüm*

| Çözüm | Farklı değer | En dolu ÷ ortalama |
|---|---|---|
| Önce: `bolge` | 8 | 2,14 |
| Tuzlama: en büyük değer (Akdeniz) → Akdeniz#0…#7 | — | **2,57** (kötüleşti) |
| Bileşik anahtar: (`bolge`, `tarih`) | 112 | **1,30** |
| Bileşik anahtar: (`bolge`, `sensor_id`) | 407 | 1,36 |

Tuzlama sıcak değeri parçalara bölmek için vardır (H05 §6). Burada sıcak değer olmadığı için tek bir değeri 8'e bölmek
çakışmaları azaltmadı, artırdı (2,14 → 2,57). Farklı değer sayısını artıran bileşik anahtar dengeyi 1,30'a indirdi.

**Toplu taraftaki kararımız.**
- Dosya düzeni `tarih` (5.2): okuma tarafında gün budaması için. Burada denge sorunu yok, çünkü `repartition("tarih")`
  her günü tek dosyaya yazıyor ve günler eşit büyüklükte (Spark UI'da ana aşamanın 14 görevi 0,8–0,9 s sürdü, 7.3).
- Toplulaştırma anahtarı `sensor_id` (Toplu 2): 1,32 ile sensör düzeyindeki en dengeli aday.
- `bolge` gibi az değerli bir anahtara göre veri dağıtmak gerekseydi tek başına değil `(bolge, tarih)` olarak dağıtırdık.
*Alternatif: tuzlama — verimizde sıcak değer olmadığını ölçtüğümüz ve tuzlama dengeyi 2,14'ten 2,57'ye kötüleştirdiği
için seçmedik.*

## 6.2 Tekrar eden olaylar ve idempotentlik

Üretici bazı olayları bilerek iki kez yazıyor. Bütün alanları aynı olan satırları saydık: **6.036 fazladan kopya
(%0,201)**. Bu sayı üreticinin kendi bildirdiği tekrar sayısıyla birebir aynı (`kanit/uretim-toplu.txt`: "içinde 6.036
tekrar"). Yani olay kimliği olmasa da bütün alanlara göre karşılaştırma tekrarları eksiksiz buluyor.

**Sonucu bozuyor mu?** Evet. Tekilleştirmeden sayınca **200 sensörün hepsinin** ölçüm sayısı değişiyor, en büyük fark
46 satır. Toplu 2'nin kayıp oranı ölçüm sayısına dayandığı için tekrarlar kaybı olduğundan az gösterirdi. Bu yüzden temiz
tabloyu üretirken bütün alanlara göre tekilleştiriyoruz (`dropDuplicates`, `is/ortak_toplu.py` → `temizle()`; hem `t4_kirli.py` hem `toplu_is.py` bunu çağırır). Betik `overwrite` ile
yazıyor: aynı ham veriyle ikinci kez çalışırsa aynı temiz tabloyu üretir, sonucu ikinci kez değiştirmez (idempotent;
H03 ders notu §2).
*Alternatif: tekrarları tutup sonuçta "yaklaşık" saymak — 200 sensörün hepsinin sayısını değiştirdiği için seçmedik.
Alternatif: yalnızca `(sensor_id, olay_zamani)` çiftine göre tekilleştirmek — aynı milisaniyede aynı sensörden iki farklı
ölçüm gelirse birini yanlışlıkla atardı. Bütün alanlar karşılaştırıldığında bu risk yok ve sayı üreticininkiyle tuttu.*
