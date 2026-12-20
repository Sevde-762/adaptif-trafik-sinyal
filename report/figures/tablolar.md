# Sonuç tabloları

Tüm değerler 3 seed (1, 2, 3) ortalamasıdır; parantez içi standart sapmadır.

## Normal

| Metrik | Sabit zamanlı | Adaptif | Değişim |
|---|---|---|---|
| Bekleme süresi (sn) | 18.10 (0.31) | 18.13 (0.41) | -0.1% |
| Seyahat süresi (sn) | 81.07 (0.77) | 81.10 (1.00) | -0.0% |
| Zaman kaybı (sn) | 33.46 (0.64) | 33.49 (0.80) | -0.1% |
| Ortalama hız (m/s) | 11.56 (0.07) | 11.56 (0.08) | +0.0% |
| Duruş sayısı (araç başına) | 0.88 (0.02) | 0.88 (0.02) | -0.3% |
| Throughput (araç/saat) | 1555.33 (33.95) | 1555.67 (35.47) | +0.0% |
| Ortalama kuyruk (m) | 15.95 (0.75) | 15.98 (0.73) | -0.2% |
| Maksimum kuyruk (m) | 133.22 (18.73) | 130.66 (19.74) | +1.9% |

## S1: Bağdat ani talep

| Metrik | Sabit zamanlı | Adaptif | Değişim |
|---|---|---|---|
| Bekleme süresi (sn) | 24.14 (0.39) | 21.22 (0.48) | +12.1% |
| Seyahat süresi (sn) | 97.69 (0.62) | 93.33 (0.96) | +4.5% |
| Zaman kaybı (sn) | 47.35 (0.42) | 42.98 (0.71) | +9.2% |
| Ortalama hız (m/s) | 10.74 (0.11) | 10.89 (0.10) | +1.4% |
| Duruş sayısı (araç başına) | 1.21 (0.02) | 1.12 (0.03) | +7.2% |
| Throughput (araç/saat) | 1763.33 (52.20) | 1763.00 (51.64) | -0.0% |
| Ortalama kuyruk (m) | 23.94 (1.08) | 20.98 (0.95) | +12.4% |
| Maksimum kuyruk (m) | 244.06 (15.62) | 191.53 (8.66) | +21.5% |

## S2: Çetin Emeç şerit kapanması

| Metrik | Sabit zamanlı | Adaptif | Değişim |
|---|---|---|---|
| Bekleme süresi (sn) | 26.78 (1.45) | 16.53 (0.74) | +38.3% |
| Seyahat süresi (sn) | 101.89 (8.84) | 76.83 (1.38) | +24.6% |
| Zaman kaybı (sn) | 44.85 (1.87) | 31.11 (1.16) | +30.6% |
| Ortalama hız (m/s) | 9.92 (0.12) | 11.61 (0.14) | +17.0% |
| Duruş sayısı (araç başına) | 1.11 (0.02) | 0.84 (0.04) | +23.8% |
| Throughput (araç/saat) | 2103.67 (75.11) | 2101.67 (73.66) | -0.1% |
| Ortalama kuyruk (m) | 39.20 (3.78) | 21.53 (0.75) | +45.1% |
| Maksimum kuyruk (m) | 411.57 (59.19) | 257.43 (15.51) | +37.5% |

Değişim sütunu: adaptif kontrolün sabit kontrole göre iyileşmesi. Pozitif değer iyileşme, negatif değer kötüleşme demektir (bekleme, kuyruk vb. için azalma; hız ve throughput için artış).
