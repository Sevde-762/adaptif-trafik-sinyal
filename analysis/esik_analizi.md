# Eşik değerleri analizi (4. görev)

## Amaç
Karar servisinin (`decision/decision_service.py`) her kavşak için LOW / MEDIUM / HIGH seviyesini belirlerken kullandığı eşikleri, simülasyon verisine dayanarak seçmek.

## Gösterge
Karar servisi, Spark'ın pencere bazında hesapladığı `avg_queue_length` göstergesini kullanır.

- **Kuyruk:** Bir adımdaki kuyruk, köprünün ölçtüğü şeritlerde duran (hızı 0,1 m/s altında olan) araç sayısıdır (`getLastStepHaltingNumber`).
- **Pencere:** 10 saniyelik pencerelerde bu kuyruğun ortalaması alınır.
- **Ölçülen şeritler:** Kavşağın kontrol ettiği şeritler ve `bridge/measure_edges.json` ile eklenen yol parçaları:

| Kavşak | Ek ölçüm yolları |
|---|---|
| GS_1570458616 (üst) | 1239892256#5 |
| GS_1568106160 (alt) | 139716490, 1505133141#0 |
| GS_11781404280 (sağ) | 1422691302#0, 154171411 |

## Yöntem
1. Üç senaryo × üç seed (1, 2, 3), her kavşakta `fixed` plan ile koşturuldu.
2. Köprüyle aynı şekilde her simülasyon saniyesinde kuyruk ölçüldü ve 10 saniyelik pencerelerde ortalaması alındı.
3. Normal senaryo ile yoğunluk dönemindeki pencere değerleri karşılaştırıldı. Yoğunluk dönemleri: S1 için 1200–2400 sn, S2 için 900–2700 sn. Her iki dönemin ilk 300 saniyesi ısınma süresi olarak dışarıda bırakıldı.
4. Önerilen eşikler, karar servisinin `decide()` fonksiyonu **aynen** kullanılarak Kafka ve Spark olmadan, TraCI ile kapalı döngüde denendi. Bu denemede pencere 10 simülasyon saniyesi, komut gecikmesi 5 simülasyon saniyesi alındı.

## Pencere değerleri (`avg_queue_length`, araç)

| Kavşak | Ölçüm | Normal p50 | Normal p95 | Yoğun p50 | Yoğun p75 |
|---|---|---|---|---|---|
| Üst | sadece kontrol şeritleri | 2,2 | 6,4 | 5,1 | 11,8 |
| Üst | ek yollarla | 2,2 | 6,4 | 6,5 | 15,2 |
| Alt | sadece kontrol şeritleri | 2,3 | 4,5 | 2,0 | 3,0 |
| Alt | ek yollarla | 2,6 | 8,5 | 17,3 | 30,1 |
| Sağ | ek yollarla | 1,0 | 2,8 | 2,0 | 3,1 |

**Bulgular:**
- **Alt kavşak:** Ek ölçüm yolları olmadan alt kavşaktaki sıkışma hiç görülmüyor. Kavşağa giren son parça 8 m olduğu için kuyruk onun gerisinde birikiyor. Bu yüzden `measure_edges.json` zorunlu.
- **Sağ kavşak:** Bu kavşak S1'de bile çok sıkışmıyor, çünkü Bağdat Caddesi burada 3 şeritli. Eşik yüksek tutuldu, kavşak çoğunlukla `fixed` planında kalıyor.

## Önerilen eşikler (`analysis/config_onerisi.json`)

| Kavşak | low_max | high_enter | high_exit | program_high |
|---|---|---|---|---|
| Üst | 3 | 8 | 5 | high_main |
| Alt | 5 | 12 | 8 | high_main |
| Sağ | 2 | 6 | 4 | high_main |

Ortak ayarlar: `consecutive_windows = 3`, `min_control_interval_s = 180`.

**Seçim mantığı:**
- `high_enter`, normal senaryodaki p95 değerinin biraz üstüne kondu. Böylece normal trafikte gereksiz plan değişikliği olmuyor.
- `high_exit`, hysteresis için `high_enter`'ın altında tutuldu.
- `low_max`, normal trafiğin ortanca (p50) değerine yakın seçildi.

## Kapalı döngü emülasyon sonucu (3 seed ortalaması, ortalama bekleme)

| Senaryo | Sabit | Adaptif (öneri) | Plan değişikliği / koşu |
|---|---|---|---|
| Normal | 18,1 sn | 18,3 sn | ~4 |
| S1 | 24,2 sn | 21,6 sn | ~10 |
| S2 | 26,8 sn | 17,3 sn | ~13 |

Hysteresis ayarlarının karşılaştırması (ortalama bekleme sn / plan değişikliği sayısı):

| consecutive_windows | min_control_interval_s | Normal | S1 | S2 |
|---|---|---|---|---|
| 3 | 60 | 18,2 / 4,7 | 20,6 / 14,0 | 16,9 / 22,7 |
| **3** | **180** | **18,3 / 4,3** | **21,6 / 9,7** | **17,3 / 12,7** |
| 6 | 180 (low_max × 0,6) | 18,2 / 0,7 | 22,6 / 2,0 | 17,4 / 4,7 |
| 9 | 120 | 18,1 / 0,0 | 24,1 / 0,0 | 26,8 / 0,0 |

**Yorum:**
- 60 sn aralıkla sistem sık sık geri dönüyor: kuyruk eriyince `fixed` plana dönülüyor, ardından kuyruk yeniden birikiyor. 180 sn bu salınımı yarıya indiriyor.
- Daha kararlı ama biraz daha az iyileşme sağlayan alternatif: `consecutive_windows = 6`, `min_control_interval_s = 180` ve düşürülmüş `low_max`.
- Pencere sayısı çok büyük tutulunca (9 pencere) sistem hiç tepki vermiyor.

## Dikkat: pencere süresi ve simülasyon hızı
Spark pencereleri **gerçek zamana** göre hesaplanıyor (`produced_at_ms`). Köprü `SPEED_FACTOR = 5` ile koşarsa 10 saniyelik pencere 50 simülasyon saniyesine karşılık gelir. Yukarıdaki eşikler 10 simülasyon saniyelik pencere için hesaplandı. Bu yüzden `WINDOW_DURATION`, yaklaşık `10 / SPEED_FACTOR` saniye olmalı; örneğin 5x hız için `"2 seconds"`.

Köprüde ayrıca şu ayarlar deneylere göre verilmeli:
- `MAX_STEPS = 4200`
- `SEED = 1 / 2 / 3`

## Sınırlılıklar
- Emülasyon Kafka ve Spark gecikmesini sabit 5 sn kabul ediyor. Gerçek sistemde gecikme farklı olabilir.
- Gerçek adaptif koşu sonuçları raporda ayrıca verilecek.
- Eşikler bu üç senaryoya göre ayarlandı. Başka talep düzeylerinde yeniden ayar gerekebilir.
