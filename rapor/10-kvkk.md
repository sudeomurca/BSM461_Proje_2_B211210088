# 10. Veri kalitesi ve bulgular (Z10) — 10.1 KVKK notu ve bölümün düzeni

> Birleştirmede 10. bölüm şu sırayla kurulur: **10.1 KVKK notu** (bu dosya) → **10.2 Kirli veri**
> (`rapor/10-kirli-veri.md` → "10.x") → **10.3 Grafikler** (`rapor/10-kirli-veri.md` → "10.y"). Yönergenin Z10
> tablosundaki üç parça (KVKK notu, kirli veri, iki grafik) bu üç alt başlıktır.

## 10.1 KVKK notu

**Soru (Adım 3.6):** Veri sözlüğümüzde kişiyi tanımlayabilecek bir alan var mı?

6698 sayılı Kişisel Verilerin Korunması Kanunu kişisel veriyi "kimliği belirli veya belirlenebilir gerçek kişiye
ilişkin her türlü bilgi" olarak tanımlar (md. 3/1-d). Bu tanıma göre alanlarımıza tek tek baktık (veri sözlüğü: Ek B):

*Tablo 10.1 — Alanlar ve kişiyle bağı*

| Alan | Nerede | Kişiyle bağı | Karar |
|---|---|---|---|
| `olay_zamani` | olay | Tek başına kimseyi tanımlamaz | Tutulur |
| `sensor_id` | olay, `sensorler.csv` | Cihaz kimliği (`sensor-001` … `sensor-200`); sahibi, adresi ya da kullanıcısı veride yok | Tutulur |
| `bolge` | olay, `sensorler.csv` | 7 coğrafi bölge (ör. Akdeniz, Marmara). Adres ya da koordinat değil | Tutulur |
| `sicaklik`, `nem`, `titresim` | olay | Makine/ortam ölçümü | Tutulur |
| `model`, `kurulum_yili` | `sensorler.csv` | Cihaz özelliği | Tutulur |

**Sonuç: veride kişisel veri yok.** Üretici bir IP adresi, kullanıcı, cihaz sahibi ya da konum koordinatı üretmiyor.
Bu yüzden maskeleme ya da kısaltma yapmadık. Gerçekte ne yaptığımız şu: hiçbir alanı kişisel veri saymadık ve
**veri modeline kişiyle bağ kurabilecek bir alan eklemedik**. Örneğin servis deposundaki belgeler
(`sensor_durum`, `uyarilar`) yalnız `sensor_id` ve ölçüm özetleri taşıyor (9.1).

**Ne zaman kişisel veriye dönüşür?** İki durumda dikkat gerekir, ikisi de bizim verimizde yok:
1. Sensör bir eve ya da tek kişinin kullandığı bir alana kurulursa, `sensor_id` + ölçüm zamanı o kişinin evde
   olup olmadığını ele verebilir. Kimliği **belirlenebilir** hâle gelir.
2. `sensorler.csv`'ye sahip, adres ya da koordinat eklenirse `sensor_id` üzerinden join ile kişiye ulaşılır.

O durumda yapacağımız: sahip bilgisini ayrı ve erişimi kısıtlı bir tabloda tutmak, analiz tablolarında yalnız
`sensor_id` bırakmak (takma ad), konumu bölge düzeyinde kaba tutmak ve saklama süresini (kart: 365 gün) bu tablo
için ayrıca gerekçelendirmek.

**Kitin güvenlik sadeleştirmesi:** kitte şifre ve TLS yok, S3 anahtarı düz metin (KIT_README §8). Kişisel veri
olmadığı için bu kitte bir KVKK riski oluşturmuyor, ama yukarıdaki iki durumdan biri gerçekleşirse ilk düzeltilecek
şey budur (3.3).
*Alternatif: `sensor_id`'yi de karma (hash) ile takma ada çevirmek — kişisel veri olmadığı için bir koruma sağlamaz.
Üstelik toplu hattın bulgularını (ör. sensor-181 … 190, Tablo 7.3) okunmaz hâle getirir. Bu yüzden seçmedik.*
