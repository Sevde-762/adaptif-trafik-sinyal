# Trafik senaryoları

Üç senaryo da aynı ağı (`../osm.net.xml.gz`) ve aynı taban talebi (`demand_normal.rou.xml`) kullanır. Trafik talebi `0–3600 s` arasında üretilir. Simülasyon, araçların ağı boşaltabilmesi için `4200 s`'de biter.

| Senaryo | Config | Ne oluyor? | Etkilenen kavşak |
|---|---|---|---|
| 0: Normal | `normal.sumocfg` | Taban talep, yaklaşık 1610 araç/saat | Hepsi (hafif) |
| 1: Ani talep artışı | `s1_bagdat_surge.sumocfg` | 1200–2400 s arasında Turgut Özal Bulvarı'ndan Bağdat Caddesi'ne +600 araç/saat | `GS_11781404280`, `GS_1570458616` |
| 2: Tek şerit kapanması | `s2_cetinemec_closure.sumocfg` | 900–2700 s arasında Çetin Emeç Bulvarı'na +1100 araç/saat; aynı aralıkta `139716490_2` şeridi kapalı (3 şeritten 2 şeride iner) | `GS_1568106160` |

## Tekrarlanabilirlik
- Araçlar `flow` tanımlarıyla, `period="exp(...)"` (Poisson geliş süreci) kullanılarak üretilir.
- Rastgelelik yalnızca SUMO'nun seed değerine bağlıdır. Aynı seed her zaman aynı trafiği üretir.
- Deneylerde 1, 2 ve 3 numaralı seed'ler kullanılır. Örnek komut: `sumo -c normal.sumocfg --seed 2`

## Sinyal planları
Her config, `../tls/signal_plans.add.xml` dosyasını yükler. Simülasyon başladığında üç kavşakta da `fixed` planı aktiftir. Adaptif kontrolde karar servisi, `traci.trafficlight.setProgram(tls_id, "high_main" | "high_side" | "fixed")` çağrısıyla planlar arasında geçiş yapar.

## Önemli not
- **Komut satırında `-a` kullanma:** Komut satırında verilen `-a` / `--additional-files` seçeneği, config dosyasındaki additional dosyalarını **değiştirir**, üstüne eklemez. Senaryo 2'deki şerit kapanması bu yüzden kaybolur. Sinyal planı dosyaları config içinde `additional-files` satırına eklenmeli.
