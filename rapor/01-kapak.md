# BSM 461 Büyük Veriye Giriş — Dönem Projesi

**IoT sensör telemetrisi ve anomali (Şablon 3)**

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş · 2026-2027 Güz · Dr. Öğr. Üyesi Sümeyye Kaynak |
| Grup kodu | **B211210088** |
| Şube | 2 |
| Şablon | iot — Şablon 3, IoT sensör telemetrisi ve anomali |
| Üyeler | Sude Nur Omurca (G231210027) · Muhammed Fatih Karataş (B211210088) · Ayberk Sevgi (G211210050) |
| Depo | https://github.com/sudeomurca/BSM461_Proje_2_B211210088 |
| Teslim commit'i | `e20c14a5325be196e93ee31e5a769914227b0899` (etiket `teslim`) |
| Teslim tarihi | 11 Aralık 2026 |

## Senaryo kartı (`kanit/senaryo.txt`)

```
SENARYO KARTI · grup B211210088 · şablon iot
Sistem             bir sensör ağı
Ortalama hız       saniyede 200 ölçüm
Tepe yük           en yoğun saatte ortalamanın 2 katı
Uyarı süresi       akış sorusunun cevabı en geç 600 saniyede çıkmalı
Geç veri           olayların %5'i en fazla 10 dakika geç gelir
Kayıp sınırı       sayıma girmeyen (geç kalıp atılan): olayların en fazla %1'i
Saklama            ham veri 365 gün saklanır
Servis sorgusu     p99 en fazla 200 ms
```
