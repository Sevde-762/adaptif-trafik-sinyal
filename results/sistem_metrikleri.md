# Sistem metrikleri (adaptif koşular)

Bu dosya, 9 adaptif koşu sırasında (18 Aralık 2026, 12:43–14:43 UTC) ClickHouse'a kaydedilen
sistem metriklerinin özetidir. Koşu listesi: `results/adaptive_runs_log.csv`.

## Ayarlar

| Ayar | Değer |
|---|---|
| Simülasyon hızı (SPEED_FACTOR) | 5x (1 gerçek saniye = 5 simülasyon saniyesi) |
| Spark pencere süresi | 2 sn (gerçek zaman) = 10 simülasyon saniyesi |
| Watermark gecikmesi | 1 sn |
| Spark tetikleme aralığı | 1 sn |
| Kavşak sayısı | 3 |
| Yayın sıklığı | Her simülasyon adımında kavşak başına 1 kayıt |

## 1. Uçtan uca gecikme

Tanım: Bir pencerenin son kaydının SUMO köprüsünde üretilmesinden (`source_produced_at`),
karar servisinin verdiği plan değişikliğinin SUMO'da uygulanmasına (`applied_at`) kadar geçen
gerçek süre. Kaynak tablo: `traffic.signal_applied` (yalnızca `status = 'applied'`).

| Senaryo | Uygulanan komut | Ortalama (sn) | Medyan (sn) | p95 (sn) | Maks. (sn) | Uygulama süresi (ms) |
|---|---|---|---|---|---|---|
| Normal | 10 | 9.16 | 7.50 | 17.73 | 24.21 | 128 |
| S1 | 28 | 7.84 | 7.40 | 10.13 | 20.82 | 127 |
| S2 | 38 | 7.98 | 7.61 | 9.85 | 21.60 | 116 |
| **Toplam / ağırlıklı ort.** | **76** | **8.08** | | | | |

- Uygulama süresi: karar servisinin kararı vermesinden (`decided_at`) köprünün planı SUMO'da
  uygulamasına kadar geçen süre (`apply_latency_ms`).
- 5x hızda 8 sn gerçek gecikme yaklaşık 40 simülasyon saniyesine karşılık gelir.

## 2. İşlenen kayıt / saniye ve akış sürekliliği

Kaynak tablo: `traffic.traffic_metrics` (Spark'ın ürettiği pencere sonuçları).

| Senaryo | Pencere sayısı | İşlenen kayıt | Kayıt/sn | Spark gecikmesi (ms) | Pencere başına min. kayıt | Pencere başına maks. kayıt |
|---|---|---|---|---|---|---|
| Normal | 3381 | 33711 | 15 | 6100 | 1 | 12 |
| S1 | 3381 | 33720 | 15 | 5800 | 1 | 10 |
| S2 | 3345 | 33402 | 15 | 5992 | 1 | 16 |

- Beklenen kayıt hızı: 3 kavşak × 5 adım/sn = 15 kayıt/sn. Ölçülen değer bununla aynıdır;
  Spark gelen akışın gerisinde kalmamıştır.
- Spark gecikmesi: pencerenin son kaydının üretilmesinden Spark'ın sonucu yazmasına kadar geçen
  süre (`processed_at - last_produced_at`). Uçtan uca gecikmenin büyük kısmı (~6 sn) buradan,
  yani pencerenin kapanması için beklenen süreden (pencere + watermark + tetikleme) gelir.
- Süreklilik: Her senaryoda kavşak ve koşu başına yaklaşık 375 pencere üretilmiştir; bu,
  simülasyon süresiyle uyumludur ve akışta kopma görülmemiştir. Pencere başına 1 kayıt yalnızca
  koşuların başındaki ve sonundaki yarım pencerelerde görülür; 10–16 arası değerler küçük
  zamanlama dalgalanmalarıdır.

## 3. Kullanılan sorgular

Senaryolar, koşu kaydındaki zaman aralıklarına göre ayrılmıştır (UTC):
normal 12:43–13:23, s1 13:23–14:02:40, s2 14:02:40–14:43.

```sql
-- Uçtan uca gecikme
SELECT multiIf(applied_at < '2026-12-18 13:23:00','normal',
               applied_at < '2026-12-18 14:02:40','s1','s2') AS senaryo,
       count() AS komut,
       round(avg(e2e_latency_ms)/1000,2) AS ort_sn,
       round(quantile(0.5)(e2e_latency_ms)/1000,2) AS medyan_sn,
       round(quantile(0.95)(e2e_latency_ms)/1000,2) AS p95_sn,
       round(max(e2e_latency_ms)/1000,2) AS maks_sn,
       round(avg(apply_latency_ms)) AS uygulama_ms
FROM traffic.signal_applied
WHERE applied_at BETWEEN '2026-12-18 12:43:00' AND '2026-12-18 14:43:00'
  AND status = 'applied'
GROUP BY senaryo ORDER BY senaryo;

-- Kayıt/sn ve süreklilik
SELECT senaryo, count() AS pencere, sum(sample_count) AS kayit,
       round(sum(sample_count)/(uniqExact(window_start)*2),1) AS kayit_sn,
       round(avg(dateDiff('millisecond', last_produced_at, processed_at))) AS spark_ms,
       min(sample_count) AS min_kayit, max(sample_count) AS maks_kayit
FROM (SELECT *, multiIf(window_start < '2026-12-18 13:23:00','normal',
                        window_start < '2026-12-18 14:02:40','s1','s2') AS senaryo
      FROM traffic.traffic_metrics
      WHERE window_start BETWEEN '2026-12-18 12:43:00' AND '2026-12-18 14:43:00')
GROUP BY senaryo ORDER BY senaryo;
```

## 4. Gözlem: plan salınımı

S2 senaryosunda alt kavşakta (GS_1568106160) plan, yaklaşık 200 simülasyon saniyesi aralıklarla
`high_main` ile `fixed` arasında gidip gelmiştir. `high_main` kuyruğu hızla erittiği için kuyruk
çıkış eşiğinin altına düşmekte, sistem `fixed`'e dönmekte, yoğun talep sürdüğü için kuyruk
yeniden birikmektedir. Geçişler minimum kontrol aralığı kuralına (180 sn) uygundur. İyileştirme
olarak `fixed`'e dönüş için daha uzun bir bekleme süresi veya daha düşük bir çıkış eşiği
denenebilir.
