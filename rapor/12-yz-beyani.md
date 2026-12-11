# 12. Yapay zekâ kullanım beyanı (Z12)

> Yönerge Bölüm 10: "hangi araç, hangi adımda, ne kadarı". **Her üye kendi satırlarını doldurur ve onaylar.**
> Aşağıdaki Ayberk satırları bu oturumdaki kullanıma göre yazıldı. Sude ve Fatih satırları [DOLDURULACAK]: ne
> kullandığınızı biz bilemeyiz, tahmin yazmıyoruz.

*Tablo 12.1 — Yapay zekâ kullanımı*

| Üye | Araç | Adım / bileşen | Ne için kullanıldı | Ne kadarı | Biz ne yaptık |
|---|---|---|---|---|---|
| Ayberk | Claude (Anthropic), Claude Code | Z1 (Adım 4) | `analiz/z1_olcek.py` hesap betiği, 4. bölümün taslağı | Betik ve metin taslağının tamamı | Girdileri `olcumler-*.csv`'den seçtik, sonuçları elle kontrol ettik (ör. 200 × 143,5 × 86.400 × 365) |
| Ayberk | Claude | Z0 (Adım 5, 15) | Omurga şeması ve garanti tablosunun taslağı | Taslağın tamamı | Her hücreyi `kanit/` dosyalarıyla karşılaştırdık; sürümleri `docker-compose.yml`'den doğruladık |
| Ayberk | Claude | Z10 (Adım 13) | KVKK notu taslağı | Taslağın tamamı | Kanun maddesini (6698, md. 3/1-d) kvkk.gov.tr metninden kontrol ettik |
| Ayberk | Claude | Z11 (Adım 14) | Kırılma tablosunun derlenmesi, `analiz/z11_kayit.py`, `analiz/z11_gec_veri.py` | Betikler ve tablo taslağının tamamı | Geç veri deneyini çalıştırdık, sayıları ölçümden aldık |
| Ayberk | Claude | Rapor (Adım 16) | Kapak, özet, ekler, `analiz/olcumler_birlestir.py` | Taslağın tamamı | Rapordaki sayıları `kanit/olcumler.csv` ile karşılaştırdık |
| Sude | [DOLDURULACAK] | Z2, Z4, Z5, Z7, Z3 (toplu), Z10 (kirli veri, grafikler) | | | |
| Fatih | [DOLDURULACAK] | Z8, Z6, Z9, Z3 (akış) | | | |

**Neyi yapay zekâya bırakmadık:** senaryo kartımızdan çıkan kararların hepsi (watermark, bölüm sayısı, servis
deposu, kodek, dosya düzeni, broadcast) ölçümle verildi ve sayılar `kanit/olcumler.csv`'deki çalıştırmalardan geliyor.
Yapay zekânın önerdiği bir sayı rapora girmedi. Ölçmediğimiz yerlerde "[ÖLÇÜLMEDİ]" ya da "hesap" yazıyor.
Kod ve metin üretilmiş olabilir; her satırdan grup olarak biz sorumluyuz (yönerge Bölüm 10).
