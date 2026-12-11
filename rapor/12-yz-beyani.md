# 12. Yapay zekâ kullanım beyanı (Z12)

> Yönerge Bölüm 10: "hangi araç, hangi adımda, ne kadarı". **Her üye kendi satırlarını doldurur ve onaylar.**
> Aşağıdaki Ayberk satırları bu oturumdaki kullanıma göre yazıldı. Sude satırlarını Sude, Fatih satırlarını
> Fatih yazdı ve onayladı.

*Tablo 12.1 — Yapay zekâ kullanımı*

| Üye | Araç | Adım / bileşen | Ne için kullanıldı | Ne kadarı | Biz ne yaptık |
|---|---|---|---|---|---|
| Ayberk | Claude (Anthropic), Claude Code | Z1 (Adım 4) | `analiz/z1_olcek.py` hesap betiği, 4. bölümün taslağı | Betik ve metin taslağının tamamı | Girdileri `olcumler-*.csv`'den seçtik, sonuçları elle kontrol ettik (ör. 200 × 143,5 × 86.400 × 365) |
| Ayberk | Claude | Z0 (Adım 5, 15) | Omurga şeması ve garanti tablosunun taslağı | Taslağın tamamı | Her hücreyi `kanit/` dosyalarıyla karşılaştırdık; sürümleri `docker-compose.yml`'den doğruladık |
| Ayberk | Claude | Z10 (Adım 13) | KVKK notu taslağı | Taslağın tamamı | Kanun maddesini (6698, md. 3/1-d) kvkk.gov.tr metninden kontrol ettik |
| Ayberk | Claude | Z11 (Adım 14) | Kırılma tablosunun derlenmesi, `analiz/z11_kayit.py`, `analiz/z11_gec_veri.py` | Betikler ve tablo taslağının tamamı | Geç veri deneyini çalıştırdık, sayıları ölçümden aldık |
| Ayberk | Claude | Rapor (Adım 16) | Kapak, özet, ekler, `analiz/olcumler_birlestir.py` | Taslağın tamamı | Rapordaki sayıları `kanit/olcumler.csv` ile karşılaştırdık |
| Sude | Claude (Anthropic), Claude Code | Z2, Z4 (Adım 6) | `is/t1_bicim.py`, `is/t2_duzen.py`: JSON ↔ Parquet, kodek ve dosya düzeni ölçüm betikleri; ölçümlerin çalıştırılması; 5.1–5.2 taslağı | Betiklerin, çalıştırmanın ve metin taslağının tamamı | Ödev yönergesini ve ders notlarını (H01–H06) sağladık; kararların ve atıfların bunlara dayanmasını istedik |
| Sude | Claude Code | Z3 toplu, Z10 kirli veri (Adım 6.5, 7) | `is/t3_sicak.py`, `is/t4_kirli.py`, `is/ortak_toplu.py` (temizleme); 6.1–6.2 ve 10.2 taslağı | Betiklerin, çalıştırmanın ve metin taslağının tamamı | Tekrar sayısının üreticinin bildirdiğiyle (6.036) tuttuğunu kontrol ettik |
| Sude | Claude Code | Z5, Z10 grafikler (Adım 8) | `is/toplu_is.py`, `analiz/toplu_grafik.py`; explain yorumu, Spark UI ekran görüntüleri, performans ölçümü; 7. bölüm ve 10.3 taslağı | Betiklerin, çalıştırmanın ve metin taslağının tamamı | Rapordaki sayıların kanıt dosyalarıyla karşılaştırılmasını ve hattın README ile baştan iki kez çalıştırılmasını istedik; iki çalıştırmada sonuç tabloları aynı çıktı |
| Sude | Claude Code | Z7 (Adım 10) | `is/t5_delta.py`, yarıda kesme deneyi; 5.3 taslağı | Betiğin, deneyin ve metin taslağının tamamı | Sonucu (Delta sağlam, çıplak Parquet okunamaz) kanıt dosyasından gözden geçirdik |
| Sude | Claude Code | Ortam (Adım 2), README 4. bölüm | Kurulum adımlarının belirlenmesi, README toplu hat komutları, `01-sude.md` devir notu | Komutların ve metnin tamamı | Docker Desktop ve WSL'i kendi bilgisayarımızda kurduk (yönetici izni, yeniden başlatma) ve kitin doğrulamasını çalıştırdık |
| Fatih | Claude (Anthropic), Claude Code | Z3 akış tarafı (Adım 6.5) | `is/a1_kafka.py`, `is/a2_acks.py`: bölüm dengesi, anahtar, geç veri dağılımı, acks ölçümü; ölçümlerin çalıştırılması; 6.3–6.5 taslağı | Betiklerin, çalıştırmanın ve metin taslağının tamamı | Bölüm sayısı ve `acks` kararının ölçüme bağlanmasını istedik, sonucu kanıt dosyalarından gözden geçirdik |
| Fatih | Claude Code | Z8 (Adım 11) | `is/akis_iot.py` akış işi; `is/a3_watermark.py`, `is/a4_dogruluk.py`: watermark ve tam bir kez deneyleri; 8. bölüm taslağı | Kodun, deneylerin ve metin taslağının tamamı | Watermark ödünleşiminde kayıp sınırını koruma kararını onayladık; ölçümleri 30 dk'lık veriden sonra ≈ 37 dk'lık veriyle yeniden aldırdık, rapordaki sayıları kanıtla karşılaştırdık |
| Fatih | Claude Code | Z6, Z9 | `is/a5_servis.py` (Mongo ↔ DuckDB p99), `analiz/pano.py`; 9. bölüm taslağı | Betiklerin, çalıştırmanın ve metin taslağının tamamı | Servis deposu seçimini p99 ölçümüne göre onayladık |
| Fatih | Claude Code | Z11 katkısı, ortam, README 5. bölüm | Kırılma deneyleri K1–K4, K7 (`kanit/kirilma-akis.txt`), ortak tanımların yazılması, `kanit/ortam.png`, README akış komutları | Deneylerin, kayıtların ve metnin tamamı | Kiti kendi bilgisayarımızda çalıştırdık; Sude'nin toplu hattını gözden geçirttik, bulunan düzeltmeleri onayladık; her commit'i biz onayladık |

**Neyi yapay zekâya bırakmadık:** senaryo kartımızdan çıkan kararların hepsi (watermark, bölüm sayısı, servis
deposu, kodek, dosya düzeni, broadcast) ölçümle verildi ve sayılar `kanit/olcumler.csv`'deki çalıştırmalardan geliyor.
Yapay zekânın önerdiği bir sayı rapora girmedi. Ölçmediğimiz yerlerde "[ÖLÇÜLMEDİ]" ya da "hesap" yazıyor.
Kod ve metin üretilmiş olabilir; her satırdan grup olarak biz sorumluyuz (yönerge Bölüm 10).
