# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

İstanbul Bostancı'da (Kadıköy) birbirine bağlı üç sinyalize kavşağın trafiğini SUMO ile simüle eden,
kavşak verilerini Kafka ve Spark Structured Streaming ile gerçek zamanlı işleyen ve trafik yoğunluğuna
göre sinyal planını eşik tabanlı kurallarla değiştiren bir prototip sistem.

Sistem makine öğrenmesi kullanmaz; kararlar ölçülebilir göstergelere (kuyruk uzunluğu) dayalı eşik
kuralları, histerezis, ardışık pencere koşulu ve minimum kontrol aralığı ile verilir.

**Hızlı başlangıç:** Docker Desktop açıkken `docker compose up` → http://localhost:3000 (`admin` / `admin`).
Ayrıntılar için [Kurulum ve çalıştırma](#9-kurulum-ve-çalıştırma) bölümüne bakın.

## İçindekiler

0. [Özet](#0-özet)
1. [Problem tanımı ve amaç](#1-problem-tanımı-ve-amaç)
2. [Seçilen konum ve yol ağı](#2-seçilen-konum-ve-yol-ağı)
3. [Veri ve senaryo hazırlama](#3-veri-ve-senaryo-hazırlama)
4. [Yazılım mimarisi](#4-yazılım-mimarisi)
5. [Eşik (threshold) mantığı](#5-eşik-threshold-mantığı)
6. [Deneysel tasarım](#6-deneysel-tasarım)
7. [Sonuçlar](#7-sonuçlar)
8. [Tartışma](#8-tartışma)
9. [Kurulum ve çalıştırma](#9-kurulum-ve-çalıştırma)
10. [Deneyleri yeniden üretme](#10-deneyleri-yeniden-üretme)
11. [Yapılandırma ve başka bir ağla kullanma](#11-yapılandırma-ve-başka-bir-ağla-kullanma)
12. [Kullanılan araçlar, kütüphaneler ve veri kaynakları](#12-kullanılan-araçlar-kütüphaneler-ve-veri-kaynakları)

---

## 0. Özet

Bu çalışmada İstanbul Kadıköy, Bostancı'da birbirine bağlı üç sinyalize kavşak için gerçek zamanlı veri
akışına dayalı, eşik tabanlı bir adaptif trafik sinyal kontrol sistemi geliştirilmiştir. Yol ağı
OpenStreetMap'ten alınarak SUMO'ya aktarılmış; trafik talebi bir normal ve iki yoğunluk/bozulma senaryosu
için sentetik ve tekrarlanabilir biçimde üretilmiştir. Simülasyondan TraCI ile alınan kavşak ölçümleri
Apache Kafka üzerinden Spark Structured Streaming'e aktarılmakta, kısa zaman pencerelerinde hesaplanan
kuyruk göstergelerine göre ayrı bir karar servisi önceden tanımlı sinyal planları arasında geçiş
yapmaktadır; tüm veriler ClickHouse'ta saklanmakta ve Grafana'da izlenmektedir. Sistem makine öğrenmesi
kullanmaz. Sabit zamanlı ve adaptif kontrol aynı ağ ve aynı talep altında üç farklı seed ile
karşılaştırılmıştır. Adaptif kontrol normal trafikte sabit kontrolle aynı sonucu verirken, Bağdat
Caddesi'ndeki ani talep artışında araç başına bekleme süresini %12,1, Çetin Emeç Bulvarı'ndaki şerit
kapanmasında ise %38,3 azaltmıştır.

**Öne çıkan sonuçlar (3 seed ortalaması, sabit zamanlı kontrole göre):**

| Senaryo | Araç başına bekleme | Ortalama kuyruk | Seyahat süresi |
|---|---|---|---|
| Normal | 18,10 → 18,13 sn (değişim yok) | ≈ %0 | ≈ %0 |
| S1: Bağdat ani talep | 24,14 → 21,22 sn (**%12,1 iyileşme**) | %12,4 iyileşme | %4,5 iyileşme |
| S2: Çetin Emeç şerit kapanması | 26,78 → 16,53 sn (**%38,3 iyileşme**) | %45,1 iyileşme | %24,6 iyileşme |

Sistem tarafında uçtan uca gecikme (SUMO'da verinin üretilmesinden planın uygulanmasına kadar)
ortalama **8,1 sn** (medyan ≈ 7,5 sn), Spark işleme hızı **15 kayıt/sn** olarak ölçülmüş ve akışta kopma görülmemiştir.

---

## 1. Problem tanımı ve amaç

### 1.1 Problem

Kentsel kavşakların çoğunda sinyaller sabit zamanlı planlarla yönetilir: her yöne verilecek yeşil süresi
ortalama talebe göre önceden belirlenir ve gün içinde değişmez. Bu yaklaşım talep düzenli olduğunda yeterli
olsa da talepteki kısa süreli ve bölgesel değişimlere uyum sağlayamaz. Bir etkinlik çıkışı, iskeleye gelen
bir vapurun ardından oluşan ani akış ya da yol çalışması nedeniyle bir şeridin kapanması gibi durumlarda
yoğun yöne verilen yeşil yetersiz kalırken trafiğin az olduğu yönde yeşil süre boşa harcanır.

Sorun birbirine yakın kavşaklarda daha da büyür. Bir kavşakta biriken kuyruk geriye doğru uzayarak komşu
kavşağın çıkışını tıkayabilir ve yerel bir sıkışma kısa sürede ağın bir bölümüne yayılabilir. Planların
elle güncellenmesi bu tür hızlı değişimlere yetişemeyeceği için trafiğin anlık durumunu ölçen ve sinyal
planını buna göre otomatik değiştiren bir mekanizmaya ihtiyaç vardır.

### 1.2 Amaç

Bu projenin amacı, makine öğrenmesi kullanmadan, gerçek zamanlı veri akışından hesaplanan ölçülebilir
göstergelere (kuyruk uzunluğu) dayalı eşik tabanlı bir sinyal kontrol mekanizması geliştirmektir. Sistem
simülasyondan gelen veriyi büyük veri araçlarıyla (Kafka, Spark Structured Streaming) işlemekte, kararları
açık ve yorumlanabilir kurallarla vermekte ve kararları simülasyona geri uygulamaktadır. Geliştirilen
adaptif kontrol, sabit zamanlı kontrolle hem trafik performansı (bekleme, kuyruk, seyahat süresi vb.) hem
de sistem performansı (uçtan uca gecikme, işlenen kayıt/sn) açısından karşılaştırılmıştır.

### 1.3 Kapsam

- Gerçek bir konumdan (İstanbul, Bostancı) alınmış, birbirine bağlı **3 sinyalize kavşak**
- **1 normal + 2 yoğunluk/bozulma** senaryosu
- SUMO → Kafka → Spark Structured Streaming → karar servisi → SUMO kapalı döngüsü
- Sabit zamanlı ve adaptif kontrolün **3'er farklı seed** ile karşılaştırılması
- Makine öğrenmesi veya pekiştirmeli öğrenme **kullanılmamıştır**

---

## 2. Seçilen konum ve yol ağı

### 2.1 Konum

Simülasyon alanı olarak İstanbul'un Kadıköy ilçesinde, Bostancı'da Bağdat Caddesi, Kasadar Sokak ve Çetin Emeç Bulvarı'nın oluşturduğu üçgen bölge seçilmiştir. Bu üçgenin köşelerinde birbirine yakın üç sinyalize kavşak bulunur. Kavşaklar aynı yol halkasını paylaştığı için birinde oluşan kuyruk diğerlerine giren ve onlardan çıkan akışı doğrudan etkiler; bu nedenle bölge, birbirini etkileyen bağlantılı kavşaklar koşulunu sağlar.

Bölgenin seçilmesinde gerçek yoğunluk kaynaklarına yakın olması da etkili olmuştur: Bağdat Caddesi Anadolu yakasının en yoğun ana arterlerinden biridir, Çetin Emeç Bulvarı ise sahil yolu ve Bostancı iskelesi bağlantısı nedeniyle yoğun trafik taşır. Bu yapı, bir yönde ani talep artışı (Bağdat Caddesi) ve bir yolda kapasite düşüşü (Çetin Emeç Bulvarı) gibi senaryoların gerçekçi biçimde kurulmasına olanak tanımıştır.

Konum seçiminde Bağdat Caddesi üzerindeki farklı kavşak grupları da incelenmiştir. Bölgedeki Turgut Özal kavşağı ışığı, üçgenin dışında kaldığı ve diğer üç kavşakla aynı akış halkasına bağlı olmadığı için kapsam dışında bırakılmıştır.

| Kavşak | SUMO kimliği | Konum |
|---|---|---|
| Üst kavşak | `GS_1570458616` | Bağdat Caddesi × Kasadar Sokak |
| Alt kavşak | `GS_1568106160` | Kasadar Sokak × Çetin Emeç Bulvarı |
| Sağ kavşak | `GS_11781404280` | Bağdat Caddesi × Bahçelerarası bağlantısı |


![Seçilen bölge ve üç kavşak (© OpenStreetMap katkıcıları)](report/figures/konum_osm.png)

![SUMO ağı ve üç kavşak](report/figures/sumo_ag.png)

### 2.2 Ağın oluşturulması

Yol ağı, SUMO 1.29.0 ile gelen OSM Web Wizard aracı kullanılarak OpenStreetMap verisinden oluşturulmuştur. Haritada üç kavşağı ve çevresindeki yolları kapsayan alan seçilmiş, araç türü olarak yalnızca otomobil (passenger) işaretlenmiştir. Araç, bölgenin OSM verisini indirerek SUMO ağına (`sumo/osm.net.xml.gz`) dönüştürmüştür.

OSM'den gelen sinyalize kavşaklar ağa trafiğe duyarlı (actuated) varsayılan bir sinyal planıyla (`0`) aktarılır. Sabit zamanlı ve adaptif kontrolün adil biçimde karşılaştırılabilmesi için bu plan kullanılmamış; her kavşak için kendi tanımladığımız planlar (`fixed`, `high_main`, `high_side`) ayrı bir dosyadan yüklenmiştir (bkz. Bölüm 3.3).

OSM'den üretilen ağda kavşağa doğrudan giren yollar çoğu zaman yalnızca birkaç metre uzunluğundadır. Kuyruk yalnızca bu yollarda ölçülseydi, kuyruğun büyük bölümü daha geride biriktiği için gerçek kuyruk olduğundan küçük ölçülecekti. Bu nedenle her kavşak için kuyruğun biriktiği yaklaşım yolları belirlenmiş ve ölçüme eklenmiştir (`bridge/measure_edges.json`). Köprü, kavşağın kontrol ettiği şeritlerle birlikte bu yolların şeritlerini de ölçer.

| Kavşak | Ek ölçülen yaklaşım yolları | Toplam ölçülen şerit |
|---|---|---|
| Üst (`GS_1570458616`) | `1239892256#5` | 6 |
| Alt (`GS_1568106160`) | `139716490`, `1505133141#0` | 11 |
| Sağ (`GS_11781404280`) | `1422691302#0`, `154171411` | 10 |

---

## 3. Veri ve senaryo hazırlama

### 3.1 Trafik talebi

Proje dokümanı gerçek trafik sayım verisini zorunlu tutmadığından trafik talebi sentetik olarak, kontrollü ve
tekrarlanabilir biçimde üretilmiştir. OSM Web Wizard'ın ürettiği rastgele test trafiği (saatte yaklaşık 92
araç) kavşaklarda hiç sıkışma oluşturmadığı için deneylerde kullanılmamıştır.

Talep, SUMO'nun `flow` tanımlarıyla `sumo/scenarios/demand_*.rou.xml` dosyalarında verilmiştir. Taban
talepte (`demand_normal.rou.xml`) ağın giriş ve çıkış noktaları arasında 14 başlangıç–varış çifti için
araç/saat değerleri tanımlanmıştır; toplam talep yaklaşık **1610 araç/saat**tir. En büyük akışlar Çetin Emeç
Bulvarı'ndan Turgut Özal Bulvarı yönüne (550 araç/saat) ve Turgut Özal Bulvarı'ndan Bağdat Caddesi
bağlantılarına doğrudur.

- **Geliş süreci:** Her akışta araçlar `period="exp(λ)"` ile, yani Poisson geliş süreciyle ağa girer
  (λ = araç/saniye). Böylece araçlar eşit aralıklarla değil, gerçek trafiğe benzer biçimde rastgele gelir.
- **Tekrarlanabilirlik:** Rastgelelik yalnızca SUMO'nun seed değerine bağlıdır. Aynı seed her zaman aynı
  trafiği üretir; sabit zamanlı koşuların iki farklı bilgisayarda birebir aynı sonucu verdiği doğrulanmıştır.
- **Araç tipi:** Tek bir binek araç tipi (`passenger`), hız farklılığı için `speedDev = 0.1`.
- **Süre:** Talep 0–3600 sn arasında üretilir; simülasyon 4200 sn'de biter. Son 600 sn, ağdaki araçların
  yolculuklarını tamamlayabilmesi içindir.

### 3.2 Senaryolar

| Senaryo | Dosya | Tanım | Etkilenen kavşak |
|---|---|---|---|
| Normal | `normal.sumocfg` | Temel talep | — |
| S1: Bağdat ani talep | `s1_bagdat_surge.sumocfg` | 1200–2400 sn arasında Bağdat Caddesi'nde +600 araç/saat | Üst ve sağ |
| S2: Çetin Emeç şerit kapanması | `s2_cetinemec_closure.sumocfg` | 900–2700 sn arasında Çetin Emeç'te +1100 araç/saat ve 3 şeritten 1'inin kapanması | Alt |

Senaryolar, proje dokümanındaki örneklerden ikisini (belirli bir yönde ani talep artışı ve tek şerit
kapasite azalması) temsil edecek ve **farklı kavşakları** etkileyecek şekilde seçilmiştir. Böylece sistemin
yalnızca sıkışan kavşakta tepki verip diğerlerinde planı değiştirmediği de gözlenebilmektedir.

- **S1 (Bağdat ani talep):** Akşam saatlerinde ya da sahildeki bir etkinlik çıkışında Turgut Özal
  bağlantısından Bağdat Caddesi'ne yönelen ani akışı temsil eder. 20 dakika süren +600 araç/saatlik artış
  önce sağ, ardından üst kavşağa ulaşır.
- **S2 (Çetin Emeç şerit kapanması):** Yol çalışması ya da kaza nedeniyle bir şeridin kapanmasının yoğun
  saatle çakışmasını temsil eder. Alt kavşağa giden kesimde (`139716490`) üç şeritten biri 30 dakika
  boyunca kapatılır ve aynı sürede bu yöne +1100 araç/saat eklenir. Aynı ek talep şerit kapanmadan
  verildiğinde ortalama bekleme normal senaryodakiyle aynı (~18 sn) kalmaktadır; yani bu senaryodaki
  sıkışmayı yaratan, kapasitenin azalmasıdır.

### 3.3 Sinyal planları

OSM'den gelen varsayılan sinyal programı (`"0"`) incelendiğinde bunun sabit zamanlı değil, kendi kendine
ayarlanan (actuated) bir program olduğu görülmüştür. Bu program kullanılsaydı "sabit zamanlı" temel
koşular aslında kendiliğinden uyum sağlayan bir kontrolle yapılmış olacak ve karşılaştırma yanlış olacaktı.
Bu nedenle her kavşak için üç **statik** plan tanımlanmıştır (`sumo/tls/signal_plans.add.xml`).

Her kavşakta bir **ana yol** ve bir **yan yol** fazı vardır:

| Kavşak | Ana yol (faz) | Yan yol (faz) |
|---|---|---|
| Üst (`GS_1570458616`) | Bağdat Caddesi (faz 2) | Kasadar Sokak (faz 0) |
| Alt (`GS_1568106160`) | Çetin Emeç Bulvarı (faz 0) | Kasadar Sokak (faz 2) |
| Sağ (`GS_11781404280`) | Bağdat Caddesi (faz 2) | Bahçelerarası bağlantısı (faz 0) |

| Plan | Amaç | Döngü süresi (sn) | Açıklama |
|---|---|---|---|
| `fixed` | Sabit zamanlı temel plan (iki deneyde de başlangıç planı) | 90 | Ana yol 39 sn, yan yol 39 sn yeşil; her yeşilden sonra 6 sn sarı |
| `high_main` | Ana yöndeki yoğunluğu eritmek | 90 | Ana yol 57 sn, yan yol 21 sn yeşil; 6 sn sarı |
| `high_side` | Yan yoldaki yoğunluğu eritmek | 90 | Ana yol 21 sn, yan yol 57 sn yeşil; 6 sn sarı (deneylerde kullanılmadı) |

Tasarımda dikkat edilen noktalar:

- **Aynı döngü ve faz sırası:** Üç planda da döngü süresi 90 sn ve faz sırası aynıdır; yalnızca yeşil
  süreleri değişir. Bu sayede plan değiştiğinde faz numaraları aynı anlama gelir ve geçişte tutarsız bir
  ışık durumu oluşmaz.
- **OSM planından türetme:** Sarı süreleri (6 sn) ve `fixed` plandaki eşit bölüşüm OSM'den gelen varsayılan
  plandan alınmıştır; fark, planın statik olmasıdır.
- **Başlangıç planı:** SUMO aynı kavşak için en son yüklenen planı başlangıçta etkin yapar; bu yüzden
  dosyada `fixed` her kavşakta en sona yazılmıştır. Sabit zamanlı koşu scripti her koşudan önce üç kavşağın
  `fixed` ile başladığını TraCI ile doğrular; adaptif koşularda köprü de `INITIAL_PROGRAM=fixed` ayarını
  uygular.
- **`high_side`:** Senaryolarımızdaki sıkışmalar ana yollarda oluştuğu için karar servisi yalnızca `fixed`
  ve `high_main` arasında geçiş yapmaktadır. `high_side`, yan yol yoğunluğu için tanımlı olup ileride
  kullanılabilir.

---

## 4. Yazılım mimarisi

### 4.1 Genel yapı

Sistem, her biri tek bir işten sorumlu yedi servisten oluşan servis tabanlı bir mimariyle tasarlanmıştır. Her servis ayrı bir Docker konteynerinde çalışır ve servislerin tamamı `docker-compose.yml` dosyasında tanımlanmıştır; bu sayede sistem tek bir `docker compose up` komutuyla, başka bir bilgisayarda da aynı biçimde başlatılabilir. Servisler birbirleriyle doğrudan değil, Kafka topic'leri üzerinden haberleşir. Bu gevşek bağlılık sayesinde bir servis değiştirildiğinde veya yeniden başlatıldığında diğerlerinin değiştirilmesi gerekmez.

Döngü şu şekilde işler: SUMO köprüsü (`sumo-bridge`) simülasyondaki kavşakların durumunu okuyup Kafka'ya gönderir, Spark bu akışı kısa zaman pencerelerinde işleyerek kavşak göstergelerini üretir, karar servisi bu göstergelere eşik kurallarını uygulayarak gerekirse plan değiştirme komutu üretir ve köprü bu komutu SUMO'da uygular. Böylece veri simülasyondan çıkıp işlenir, karara dönüşür ve tekrar simülasyona geri beslenir. Tüm ara sonuçlar ClickHouse'ta saklanır ve Grafana panosunda gerçek zamanlı izlenir.

Yapılandırma parametreleri kod içine gömülmemiştir. Simülasyon hızı, Spark pencere ayarları, topic adları, senaryo, seed ve kullanıcı bilgileri `.env` dosyasından; eşik değerleri `decision/config.json` dosyasından; ölçülecek yollar `bridge/measure_edges.json` dosyasından okunur. Docker Compose, `.env` dosyasındaki değerleri ilgili servislere ortam değişkeni olarak aktarır.

```mermaid
flowchart LR
    subgraph SIM[Simülasyon]
        SUMO[SUMO<br/>Bostancı ağı]
    end
    subgraph BR[sumo-bridge · Python + TraCI]
        P[Üretici<br/>kavşak ölçümleri]
        A[Uygulayıcı<br/>setProgram]
    end
    subgraph K[Apache Kafka]
        T1[(traffic-raw)]
        T2[(traffic-metrics)]
        T3[(signal-commands)]
        T4[(signal-applied)]
    end
    SP[Spark Structured Streaming<br/>pencere tabanlı göstergeler]
    D[decision-service<br/>eşik kuralları]
    CH[(ClickHouse)]
    G[Grafana]

    SUMO -- her adım --> P --> T1 --> SP --> T2 --> D --> T3 --> A
    A -- plan değişikliği --> SUMO
    A --> T4
    T2 --> CH
    T3 --> CH
    T4 --> CH
    CH --> G
```

#### Servisler

| Servis | Görev |
|---|---|
| `kafka` | Mesaj aracısı (KRaft modu, Zookeeper yok) |
| `kafka-init` | Topic'leri oluşturur ve kapanır |
| `spark` | `traffic-raw` akışını pencerelerde işler, kavşak göstergelerini `traffic-metrics`'e yazar |
| `decision-service` | Göstergelere eşik kurallarını uygular, plan değişikliği komutlarını `signal-commands`'e yazar |
| `sumo-bridge` | SUMO'yu TraCI ile çalıştırır, veriyi Kafka'ya gönderir, gelen komutları SUMO'da uygular |
| `clickhouse` | Metrikleri, kararları ve uygulanan komutları saklar (Kafka engine + materialized view) |
| `grafana` | Gerçek zamanlı gösterge paneli |

#### Kafka topic'leri

| Topic | İçerik |
|---|---|
| `traffic-raw` | Her adımda kavşak başına ham ölçüm (araç sayısı, kuyruk, bekleme, hız, doluluk, aktif plan) |
| `traffic-metrics` | Spark'ın pencere sonuçları (ortalama/maksimum kuyruk, ortalama bekleme, hız, doluluk) |
| `signal-commands` | Karar servisinin plan değiştirme komutları |
| `signal-applied` | Köprünün uyguladığı komutlar ve zaman damgaları (gecikme ölçümü için) |

### 4.2 Veri akışı

Bir ölçümün sistemdeki yolculuğu dört adımda gerçekleşir:

1. **Üretim:** `sumo-bridge`, her simülasyon adımında (1 simülasyon saniyesi) her kavşak için TraCI ile ölçülen şeritlerdeki araç sayısını, duran araç sayısını (kuyruk), toplam bekleme süresini, ortalama hızı, doluluğu ve kavşağın aktif planını okur. Bu değerler, üretildiği anın zaman damgasıyla (`produced_at_ms`) birlikte JSON olarak `traffic-raw` topic'ine gönderilir. Simülasyon gerçek zamanın 5 katı hızda çalıştığı için saniyede 3 kavşak × 5 adım = 15 kayıt üretilir.
2. **Pencereleme:** Spark Structured Streaming, `traffic-raw` akışını okur ve kayıtları kavşak bazında 2 saniyelik zaman pencerelerinde gruplar. 5 kat hızda 2 saniye, simülasyonda 10 saniyeye karşılık gelir. Her pencere için ortalama ve maksimum kuyruk, ortalama bekleme, hız ve doluluk hesaplanarak `traffic-metrics` topic'ine yazılır. Geç gelen kayıtlar için 1 saniyelik watermark kullanılır.
3. **Karar:** `decision-service`, `traffic-metrics` topic'ini dinler ve her pencere sonucunu ilgili kavşağın eşik kurallarına göre değerlendirir (bkz. Bölüm 5.1). Plan değişikliği gerekiyorsa, kaynak verinin zaman damgası ve kararın verildiği an ile birlikte `signal-commands` topic'ine bir komut yazar.
4. **Uygulama:** `sumo-bridge`, her simülasyon adımında `signal-commands` topic'ini kontrol eder ve gelen komutu `traci.trafficlight.setProgram` ile SUMO'da uygular. Sonucu (uygulandı, bilinmeyen plan veya bilinmeyen kavşak) uygulama anının zaman damgasıyla birlikte `signal-applied` topic'ine yazar. Uçtan uca gecikme bu zaman damgalarından hesaplanır.

Örnek bir `traffic-raw` mesajı:

```json
{
  "tls_id": "GS_1568106160",
  "sim_time": 1112.0,
  "produced_at_ms": 1766068925123,
  "vehicle_count": 21,
  "queue_length": 14,
  "total_waiting_time": 182.0,
  "avg_speed": 1.85,
  "occupancy": 0.37,
  "program_id": "fixed",
  "phase": 2
}
```

**Spark'ın pencere başına ürettiği göstergeler:**

| Gösterge | Açıklama |
|---|---|
| `avg_queue_length`, `max_queue_length` | Ölçülen şeritlerde duran (hızı < 0,1 m/s) araç sayısı |
| `avg_waiting_time` | Toplam bekleme süresi |
| `avg_speed` | Ortalama hız |
| `avg_occupancy` | Şerit doluluğu |
| `avg_vehicle_count` | Araç sayısı |
| `sample_count` | Pencereye düşen kayıt sayısı |

### 4.3 Tasarım kararları

**Analiz ve kontrolün ayrılması.** Kararlar Spark içinde değil, ayrı bir karar servisinde verilir. Spark yalnızca göstergeleri hesaplar; hangi göstergeye hangi eşikle bakılacağını bilmez. Böylece eşikler veya karar kuralları değiştirildiğinde Spark işine dokunmak gerekmez; karar servisi yeniden başlatılması kolay, küçük bir Python servisi olarak kalır. Karar servisi her kavşağın son plan değişikliği zamanı ve ardışık pencere sayacı gibi durum bilgilerini de tuttuğu için bu mantığın akış işleme katmanından ayrı olması daha sade bir tasarım sağlamıştır.

**Simülasyon hızı ve pencere süresi.** Simülasyon gerçek zamanda çalışsaydı her deney koşusu 70 dakika sürecekti. Bu nedenle simülasyon gerçek zamanın 5 katı hızda çalıştırılmıştır. Spark pencereleri gerçek zamana göre çalıştığından pencere süresi de hıza göre ölçeklenmiştir: 2 saniyelik pencere simülasyonda 10 saniyeye karşılık gelir. İlk denemelerde kullanılan 10 saniyelik pencere simülasyonda 50 saniyeye denk geldiği ve kısa süreli kuyruk değişimlerini kaçırdığı için kısaltılmıştır.

**Komutların okunması.** Köprü, her simülasyon adımında komut topic'ini beklemeden (zaman aşımı 0) kontrol eder. İlk sürümde Kafka tüketici grubu kullanılmış, ancak grup katılımı bu kadar kısa bekleme süreleriyle hiç tamamlanmadığı için komutlar okunamamıştır. Bu nedenle köprü tüketici grubu yerine topic bölümüne doğrudan bağlanır (assign) ve başlangıçta en son konuma geçer; böylece önceki koşulardan kalan eski komutları da okumaz.

**Gecikmenin ölçülmesi.** Uçtan uca gecikmenin ölçülebilmesi için zaman damgaları mesajlarla birlikte taşınır: köprünün veriyi ürettiği an Spark'ın pencere sonucuna, oradan karar servisinin komutuna ve son olarak köprünün `signal-applied` kaydına aktarılır. Böylece her uygulanan komut için verinin üretilmesinden planın uygulanmasına kadar geçen süre doğrudan hesaplanabilir.

**Verinin saklanması.** ClickHouse, Kafka topic'lerini Kafka tablo motoru ile doğrudan okur ve materialized view'lar aracılığıyla kalıcı tablolara yazar. Bu sayede Kafka'dan veritabanına veri aktarmak için ayrı bir servis yazılması gerekmemiştir. Tablolar ClickHouse ilk başlatıldığında `clickhouse/init/` klasöründeki SQL dosyalarıyla otomatik oluşturulur.

**Koşular arası bağımsızlık.** Her deney koşusundan önce karar servisi yeniden başlatılır ve servis, simülasyon zamanının geri gittiğini (yeni koşu başladığını) gördüğünde kavşak durumlarını sıfırlar. Bu, bir koşunun durumunun bir sonraki koşunun kararlarını etkilemesini önler.

**Bağımlılık sürümlerinin sabitlenmesi.** Temiz bir bilgisayarda yapılan kurulum testinde köprü konteynerindeki SUMO'nun açılamadığı görülmüştür. Sebep, SUMO'nun Python paketinin iki parçadan oluşmasıdır: `eclipse-sumo` programın kendisini, `sumo-data` ise yardımcı kütüphaneleri içerir. `eclipse-sumo 1.29.0` yalnızca "`sumo-data` 1.29.0 veya üstü" şartı koyduğundan, sonradan yayınlanan `sumo-data 1.29.0.1` sürümü kurulmuş; bu sürümde bir kütüphane dosyasının (`libFOX`) adı değiştiği için program bu dosyayı bulamamıştır. Önbellekteki eski imajla çalışan bilgisayarlarda sorun görünmemiştir. `bridge/Dockerfile` içinde `sumo-data==1.29.0` da sabitlenerek kurulumun her zaman aynı, birbiriyle uyumlu sürümlerle yapılması sağlanmıştır.

### 4.4 Gösterge paneli (Grafana)

Sistemin anlık durumu Grafana panosundan izlenir. Pano, ClickHouse'taki tabloları sorgular ve 5 saniyede bir yenilenir. Veri kaynağı ve pano tanımı Grafana'nın provisioning özelliğiyle dosyalardan (`grafana/provisioning/`, `grafana/dashboards/trafik.json`) otomatik yüklendiği için sistem ilk açıldığında elle bir ayar yapmak gerekmez.

Panoda şu paneller bulunur:

- **Anlık kuyruk (3 panel):** Her kavşağın son penceredeki ortalama kuyruğu. Renkler, o kavşağın eşiklerine göre düşük (yeşil), orta (sarı) ve yüksek (kırmızı) yoğunluğu gösterir.
- **Aktif plan (3 panel):** Her kavşakta o anda çalışan sinyal planı (`fixed` mavi, `high_main` turuncu).
- **Kuyruk uzunluğu:** Üç kavşağın pencere ortalama kuyruğunun zaman içindeki değişimi.
- **Araç başına ortalama bekleme:** Toplam bekleme süresinin araç sayısına bölünmesiyle elde edilen değerin zaman içindeki değişimi.
- **Sinyal planı zaman çizelgesi:** Her kavşağın hangi zaman aralığında hangi planda olduğu. Plan değişiklikleri renkli bloklar olarak görülür.
- **Son plan değiştirme kararları:** Karar zamanı, kavşak, eski ve yeni plan bilgilerini içeren tablo.
- **Uçtan uca gecikme:** Uygulanan her komut için verinin üretilmesinden planın uygulanmasına kadar geçen süre ve ortalaması.
- **İşlenen kayıt/saniye:** Spark'ın saniyede işlediği kayıt sayısı. Akışın kesintisiz sürdüğünü gösterir.

Aşağıdaki görüntüler S2 senaryosunun (seed 3) adaptif koşusu sırasında alınmıştır.

![Grafana panosu – üst kısım](report/figures/grafana_1.png)

![Grafana panosu – alt kısım](report/figures/grafana_2.png)

---

## 5. Eşik (threshold) mantığı

### 5.1 Karar kuralları

Karar servisi, Spark'tan gelen her pencere sonucunu ilgili kavşağın eşikleriyle karşılaştırır. Kararda pencere boyunca ölçülen ortalama kuyruk uzunluğu (`avg_queue_length`, duran araç sayısı) kullanılır. Kuyruk, sinyal planının etkisini en doğrudan gösteren ve yorumlanması en kolay gösterge olduğu için seçilmiştir.

Her kavşak için üç yoğunluk seviyesi tanımlanmıştır: kuyruk `low_max` değerine eşit veya altındaysa **düşük**, `high_enter` değerine ulaştığında **yüksek**, bu ikisinin arasında ise **orta** yoğunluk. Yüksek yoğunlukta kavşağın hedef planı `high_main`, düşük yoğunlukta `fixed` olur; orta yoğunlukta mevcut plan korunur.

**Histerezis.** Kavşak yüksek yoğunluğa `high_enter` eşiğiyle girer, ancak bu seviyeden çıkması için kuyruğun daha düşük olan `high_exit` eşiğinin altına inmesi gerekir. Giriş ve çıkış için tek bir eşik kullanılsaydı, kuyruk eşiğin çevresinde dalgalandığında seviye her pencerede değişecek ve plan sürekli gidip gelecekti. İki eşik arasındaki bu boşluk, küçük dalgalanmaların plan değişikliğine yol açmasını engeller.

**Ardışık pencere koşulu.** Hedef plan aktif plandan farklı olduğunda plan hemen değiştirilmez; hedefin art arda 3 pencere boyunca (simülasyonda yaklaşık 30 saniye) aynı kalması beklenir. Böylece tek bir pencerede görülen anlık bir artış plan değişikliğine neden olmaz.

**Minimum kontrol aralığı.** Bir kavşakta plan değiştirildikten sonra en az 180 simülasyon saniyesi boyunca yeni bir değişiklik yapılmaz. Bu süre, yeni planın kuyruk üzerindeki etkisinin görülmesine fırsat verir ve planların kısa aralıklarla değişmesini sınırlar.

**Kavşak bazında eşikler.** Kavşakların büyüklüğü ve ölçülen şerit sayısı farklı olduğundan aynı kuyruk değeri her kavşakta aynı yoğunluğu ifade etmez. Bu nedenle varsayılan eşiklerin yanında her kavşak için ayrı eşikler tanımlanmıştır (aşağıdaki tablo; değerlerin nasıl seçildiği Bölüm 5.2'dedir). Örneğin 11 şeridin ölçüldüğü alt kavşakta eşikler daha yüksek tutulmuştur.

**Koşuların ayrılması.** Karar servisi, gelen pencerelerde simülasyon zamanının geri gittiğini gördüğünde yeni bir koşunun başladığını anlar ve kavşak durumlarını (sayaçlar, son değişiklik zamanı) sıfırlar.

```mermaid
stateDiagram-v2
    direction LR
    DUSUK: DÜŞÜK (kuyruk ≤ low_max)
    ORTA: ORTA
    YUKSEK: YÜKSEK
    DUSUK --> ORTA: kuyruk > low_max
    ORTA --> DUSUK: kuyruk ≤ low_max
    ORTA --> YUKSEK: kuyruk ≥ high_enter
    YUKSEK --> ORTA: kuyruk < high_exit
    DUSUK --> YUKSEK: kuyruk ≥ high_enter
    YUKSEK --> DUSUK: kuyruk ≤ low_max
```

**Plan değişikliği koşulları:**
1. Kavşağın yoğunluk seviyesi hedef planı belirler: YÜKSEK → `high_main`, DÜŞÜK → `fixed`, ORTA → mevcut plan korunur.
2. Hedef plan aktif plandan farklı olmalı ve kavşak **art arda 3 pencere** boyunca aynı seviyede (YÜKSEK veya DÜŞÜK) kalmalıdır.
3. Kavşaktaki son plan değişikliğinden bu yana en az **180 simülasyon saniyesi** geçmiş olmalıdır.

**Örnek.** S2 senaryosunun bir deneme koşusunda, Çetin Emeç Bulvarı'ndaki talep artışından sonra alt kavşağın ortalama kuyruğu `high_enter` eşiği olan 12'ye ulaşmış ve kavşak art arda üç pencerede yüksek seviyede kalmıştır. Kavşakta daha önce plan değişikliği yapılmadığı için minimum kontrol aralığı koşulu da sağlanmış ve plan simülasyonun 1112. saniyesinde `high_main`'e alınmıştır. Kuyruk eridikten sonra art arda üç pencerede `low_max` eşiği olan 5 veya altında kalmış; son değişiklikten bu yana 180 saniyeden fazla geçtiği için plan 1332. saniyede yeniden `fixed`'e döndürülmüştür.

**Kullanılan eşikler (`decision/config.json`):**

| Kavşak | `low_max` | `high_enter` | `high_exit` |
|---|---|---|---|
| Varsayılan | 3 | 8 | 5 |
| Üst (`GS_1570458616`) | 3 | 8 | 5 |
| Alt (`GS_1568106160`) | 5 | 12 | 8 |
| Sağ (`GS_11781404280`) | 2 | 6 | 4 |

Ortak parametreler: `consecutive_windows = 3`, `min_control_interval_s = 180`, normal plan `fixed`, yoğun plan `high_main`.

### 5.2 Eşik değerlerinin seçimi

Eşikler tahminle değil, simülasyon verisine bakılarak seçilmiştir (ayrıntılar: `analysis/esik_analizi.md`).

**Yöntem:**
1. Üç senaryo üç seed ile, tüm kavşaklar `fixed` planındayken koşturulmuştur.
2. Köprünün ölçümüyle aynı şekilde her simülasyon saniyesinde kuyruk (ölçülen şeritlerde duran araç
   sayısı) hesaplanmış ve 10 simülasyon saniyelik pencerelerde ortalaması alınmıştır.
3. Normal senaryodaki pencere değerleri ile yoğunluk dönemindeki değerler karşılaştırılmıştır (S1 için
   1200–2400 sn, S2 için 900–2700 sn; her iki dönemin ilk 300 sn'si ısınma süresi olarak dışarıda bırakılmıştır).

**Pencere ortalama kuyruk değerleri (araç):**

| Kavşak | Ölçüm | Normal p50 | Normal p95 | Yoğun p50 | Yoğun p75 |
|---|---|---|---|---|---|
| Üst | ek yollarla | 2,2 | 6,4 | 6,5 | 15,2 |
| Alt | yalnızca kavşağa giren şeritler | 2,3 | 4,5 | 2,0 | 3,0 |
| Alt | ek yollarla | 2,6 | 8,5 | 17,3 | 30,1 |
| Sağ | ek yollarla | 1,0 | 2,8 | 2,0 | 3,1 |

**Bulgular ve seçim mantığı:**
- Ek ölçüm yolları olmadan alt kavşaktaki sıkışma hiç görünmemektedir: kavşağa giren son yol parçası 8 m
  olduğu için kuyruk onun gerisinde birikir ve normal ile yoğun dönemin değerleri aynı çıkar. Bu nedenle
  `bridge/measure_edges.json` ile ek yaklaşım yolları ölçüme katılmıştır.
- Kavşakların normal trafik düzeyleri farklı olduğundan her kavşağa ayrı eşik verilmiştir.
  `high_enter`, normal senaryonun p95 değerinin biraz üzerine konmuştur; böylece normal trafikte gereksiz
  plan değişikliği olmaz. `high_exit` histerezis için `high_enter`'ın altında, `low_max` ise normal
  trafiğin ortanca değerine yakın seçilmiştir.
- Sağ kavşak, Bağdat Caddesi'nin bu kesimde üç şeritli olması nedeniyle S1'de bile belirgin biçimde
  sıkışmamaktadır; bu kavşak çoğunlukla `fixed` planında kalmaktadır.

**Emülasyonla doğrulama:** Önerilen eşikler, karar servisinin karar fonksiyonu (`decide()`) değiştirilmeden
kullanılarak Kafka ve Spark olmadan, TraCI ile kapalı döngüde denenmiştir (pencere 10 simülasyon sn,
komut gecikmesi 5 simülasyon sn kabul edilmiştir). Ardışık pencere sayısı ve minimum kontrol aralığı için
farklı değerler karşılaştırılmıştır (ortalama bekleme sn / koşu başına plan değişikliği):

| `consecutive_windows` | `min_control_interval_s` | Normal | S1 | S2 |
|---|---|---|---|---|
| 3 | 60 | 18,2 / 4,7 | 20,6 / 14,0 | 16,9 / 22,7 |
| **3** | **180** | **18,3 / 4,3** | **21,6 / 9,7** | **17,3 / 12,7** |
| 6 | 180 | 18,1 / 0,7 | 22,8 / 2,0 | 18,8 / 6,0 |
| 9 | 120 | 18,1 / 0,0 | 24,1 / 0,0 | 26,8 / 0,0 |

60 sn'lik aralıkla plan sık sık gidip gelmektedir: kuyruk eriyince `fixed`'e dönülmekte, talep sürdüğü için
kuyruk yeniden birikmektedir. 180 sn bu salınımı yaklaşık yarıya indirirken iyileşmenin büyük kısmını
korumaktadır; pencere sayısı çok büyük seçildiğinde (9) ise sistem hiç tepki vermemektedir. Bu nedenle
`consecutive_windows = 3` ve `min_control_interval_s = 180` seçilmiştir. Emülasyonun öngördüğü iyileşme
(S1 ≈ %11, S2 ≈ %35), tüm Docker hattıyla yapılan gerçek adaptif koşularda elde edilen sonuçlarla
(S1 %12,1, S2 %38,3) uyumludur; yani Kafka ve Spark'ın eklediği gecikme kararların etkisini bozmamıştır.

---

## 6. Deneysel tasarım

Deneyde iki kontrol yaklaşımı karşılaştırılmıştır: (i) üç kavşağın simülasyon boyunca `fixed` planında
kaldığı **sabit zamanlı kontrol** ve (ii) karar servisinin kavşak bazında `fixed` ile `high_main` arasında
geçiş yaptığı **eşik tabanlı adaptif kontrol**. Karşılaştırmanın adil olması için iki yaklaşımda ağ, rota
dosyaları, senaryo configleri, simülasyon süresi, başlangıç planı ve seed'ler aynı tutulmuştur; iki
yaklaşım arasındaki tek fark sinyal planının değişip değişmemesidir. Aynı seed aynı trafiği ürettiği için
her seed'de iki yöntem birebir aynı araçlarla karşılaştırılır.

Her senaryo 1, 2 ve 3 numaralı seed'lerle çalıştırılmış, sonuçlar üç koşunun ortalaması ve standart
sapmasıyla raporlanmıştır. Sabit zamanlı koşular SUMO tek başına (Docker gerekmeden) çalıştırılmış;
adaptif koşular tüm Docker hattıyla (köprü, Kafka, Spark, karar servisi) yapılmıştır. İki yöntemin
çıktıları aynı adlandırma düzeniyle (`<yöntem>_<senaryo>_seed<N>_*.xml`) `results/` klasörüne yazılmakta
ve aynı analiz scriptiyle işlenmektedir.

| | Sabit zamanlı | Adaptif |
|---|---|---|
| Sinyal planı | Tüm süre boyunca `fixed` | `fixed` ile başlar, karar servisi `high_main`'e geçirebilir |
| Ağ, rota dosyaları, senaryolar | Aynı | Aynı |
| Simülasyon süresi | 4200 sn | 4200 sn |
| Seed'ler | 1, 2, 3 | 1, 2, 3 |
| Koşu sayısı | 3 senaryo × 3 seed = 9 | 3 senaryo × 3 seed = 9 |
| Çalıştırma | `analysis/run_experiments.py` | `experiments/run_adaptive.py` (tüm Docker hattıyla) |

**Ölçülen metrikler:**

| Boyut | Metrik | Kaynak |
|---|---|---|
| Trafik | Bekleme süresi, seyahat süresi, zaman kaybı, ortalama hız, duruş sayısı, throughput | SUMO `tripinfo` çıktısı |
| Trafik | Ortalama ve maksimum kuyruk | SUMO `queue` çıktısı |
| Sistem | Uçtan uca gecikme | ClickHouse `signal_applied` tablosu |
| Sistem | İşlenen kayıt/sn, akış sürekliliği | ClickHouse `traffic_metrics` tablosu |
| Karşılaştırma | Yüzde değişim | `analysis/analyze_results.py` |

**Metriklerin tanımları** (araç başına ortalama; yalnızca yolculuğunu tamamlayan araçlar):

- **Bekleme süresi:** Aracın hızının 0,1 m/s'nin altında olduğu toplam süre (`waitingTime`).
- **Seyahat süresi:** Yolculuk süresi ile ağa giriş için beklenen sürenin toplamı (`duration + departDelay`).
- **Zaman kaybı:** Aracın serbest akış hızına göre kaybettiği süre (`timeLoss`).
- **Ortalama hız:** Yol uzunluğu / yolculuk süresi.
- **Duruş sayısı:** Aracın kaç kez durduğu (`waitingCount`).
- **Throughput:** Talep süresi (0–3600 sn) içinde yolculuğunu tamamlayan araç sayısı, araç/saat.
- **Kuyruk:** SUMO `queue` çıktısındaki kuyruk uzunluğu (m); her kavşak için kavşağa giren yollar ve ek
  ölçüm yollarının toplamı. Ortalama, 0–3600 sn arasındaki tüm adımlar üzerinden alınır (kuyruk olmayan
  adımlar 0 sayılır); maksimum, bu aralıktaki en büyük değerdir.
- **Yüzde değişim:** `(adaptif − sabit) / sabit × 100`. Tablolarda iyileşme yönüne göre işaretlenmiştir:
  düşük olması iyi olan metriklerde azalma, hız ve throughput'ta artış pozitif yazılır.

---

## 7. Sonuçlar

### 7.1 Trafik performansı

Aşağıdaki grafikler ve tablolar `analysis/analyze_results.py` ve `analysis/make_figures.py` ile
üretilmiştir (bkz. [Bölüm 10](#10-deneyleri-yeniden-üretme)).

![Araç başına ortalama bekleme süresi](report/figures/fig1_bekleme_suresi.png)

*Şekil 1.* Normal senaryoda iki yöntem arasında fark yoktur (18,10 ve 18,13 sn): trafik sakinken karar
servisi planı gereksiz yere değiştirmemektedir. S1'de bekleme 24,14 sn'den 21,22 sn'ye (%12,1), S2'de
26,78 sn'den 16,53 sn'ye (%38,3) düşmüştür. S2'de adaptif kontroldeki bekleme normal senaryonun da altına
inmektedir; bunun nedeni, ek talebin tamamının `high_main` ile uzun yeşil alan Çetin Emeç ana yolunda
olması ve bu araçların ortalamayı aşağı çekmesidir.

![Ortalama seyahat süresi](report/figures/fig2_seyahat_suresi.png)

*Şekil 2.* Seyahat süresindeki iyileşme S1'de %4,5, S2'de %24,6'dır. Seyahat süresinin büyük kısmı
kavşaklar arasındaki sürüşten oluştuğu için yüzde iyileşme beklemeye göre daha küçüktür. S2'de standart
sapmanın 8,84 sn'den 1,38 sn'ye düşmesi, adaptif kontrolde seyahat süresinin seed'den seed'e çok daha az
değiştiğini, yani trafiğin daha öngörülebilir hale geldiğini göstermektedir.

![Kavşak bazında kuyruk](report/figures/fig3_kavsak_kuyruk.png)

*Şekil 3.* Sabit kontrolde S1'de en uzun kuyruk üst kavşakta (ortalama ≈ 40 m), S2'de alt kavşakta
(ortalama ≈ 92 m) oluşmaktadır. Adaptif kontrol kuyruğu yalnızca bu sıkışan kavşaklarda belirgin biçimde
azaltmakta, diğer kavşaklarda kuyruk iki yöntemde neredeyse aynı kalmaktadır. Bu, kararların kavşak bazında
verildiğini ve sistemin yalnızca gereken yerde müdahale ettiğini göstermektedir.

![Kuyruğun zaman içindeki değişimi](report/figures/fig4_kuyruk_zaman.png)

*Şekil 4.* Gri alan yoğunluk dönemini göstermektedir. Sabit kontrolde kuyruk yoğunluk dönemi boyunca
büyümekte ve ancak ek talep bittikten sonra erimektedir. Adaptif kontrolde kuyruk dönemin başında sabit
kontrolle aynı biçimde artmakta (karar için art arda 3 pencere beklenmesi ve iletim gecikmesi nedeniyle
kısa bir tepki süresi vardır), ardından `high_main` devreye girince belirgin biçimde daha düşük
seyretmektedir. Adaptif eğrideki iniş çıkışlar, kuyruk eridikçe `fixed`'e dönülüp kuyruğun yeniden
birikmesinden kaynaklanan plan salınımını yansıtmaktadır (bkz. 8.3).

![Yüzde iyileşme](report/figures/fig5_iyilesme.png)

*Şekil 5.* Adaptif kontrol S1 ve S2'de tüm metriklerde iyileşme sağlamakta, normal senaryoda ise
değişim ±%1 içinde kalmaktadır. En büyük iyileşme, sıkışmanın tek bir kavşakta yoğunlaştığı S2'de ortalama
kuyrukta (%45,1) görülmektedir.

Tüm değerler 3 seed ortalamasıdır; parantez içi standart sapmadır. Değişim sütununda pozitif değer
iyileşme demektir (bekleme, kuyruk vb. için azalma; hız ve throughput için artış).

#### Normal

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

#### S1: Bağdat ani talep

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

#### S2: Çetin Emeç şerit kapanması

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

**Plan değişikliği sayıları (her senaryonun 3 adaptif koşusunun toplamı):** normal 10, S1 28, S2 38.

### 7.2 Sistem performansı

Sistem metrikleri, 9 adaptif koşu sırasında ClickHouse'a kaydedilen verilerden hesaplanmıştır. Ölçümlerin ayrıntıları ve kullanılan sorgular [`results/sistem_metrikleri.md`](results/sistem_metrikleri.md) dosyasındadır.

**Uçtan uca gecikme.** Toplam 76 plan değişikliğinde, verinin SUMO'da üretilmesinden planın SUMO'da uygulanmasına kadar geçen süre ortalama 8,08 saniye, medyan yaklaşık 7,5 saniyedir. Simülasyon 5 kat hızda çalıştığı için bu süre simülasyonda yaklaşık 40 saniyeye karşılık gelir. Gecikmenin yaklaşık 6 saniyesi Spark aşamasında oluşur. Bu süre bir işlem yavaşlığından değil, pencere tabanlı hesaplamanın doğasından kaynaklanır: Spark bir pencerenin sonucunu ancak pencere kapandıktan, watermark süresi dolduktan ve bir sonraki tetikleme geldikten sonra yazabilir (2 sn pencere + 1 sn watermark + 1 sn tetikleme). Kalan yaklaşık 2 saniye Kafka üzerinden aktarım, karar servisi ve köprünün komutu okuması için geçen süredir. Kararın verilmesinden planın SUMO'da uygulanmasına kadar geçen süre ise yalnızca 116–128 ms'dir.

Normal senaryoda ortalama gecikme (9,16 sn) diğer senaryolardan biraz yüksek çıkmıştır. Bu senaryoda yalnızca 10 komut uygulandığı için birkaç yüksek değer ortalamayı daha fazla etkilemiştir; medyan değerler (7,40–7,61 sn) üç senaryoda birbirine çok yakındır. 20 saniyenin üzerindeki birkaç uç değer koşu başlangıçlarına denk gelmektedir. Bu nedenle sonuçların değerlendirilmesinde medyan ve p95 değerleri daha güvenilirdir; p95 değerleri yoğun senaryolarda 10 saniyenin altındadır.

**İşlenen kayıt/saniye.** Köprü her simülasyon adımında kavşak başına bir kayıt ürettiği ve simülasyon saniyede 5 adım ilerlediği için beklenen kayıt hızı 3 × 5 = 15 kayıt/saniyedir. Spark'ın işlediği kayıt hızı üç senaryoda da tam olarak 15 kayıt/saniye ölçülmüştür; yani Spark gelen akışın gerisinde kalmamıştır.

**Akış sürekliliği.** Her senaryoda 3 koşu ve 3 kavşak için toplam 3345–3381 pencere üretilmiştir. Bu, koşu ve kavşak başına yaklaşık 375 pencereye karşılık gelir ve simülasyon süresiyle uyumludur. Koşuların bitiş adımlarından hesaplanan üretilen kayıt sayısı normal (33711) ve S1 (33720) senaryolarında işlenen kayıt sayısıyla birebir aynıdır; S2'de ise 33420 kaydın 18'i (%0,05) pencerelerde görünmemektedir. Bu fark, watermark süresinden geç gelen kayıtların atılmasıyla açıklanabilir, ancak nedeni ayrıca doğrulanmamıştır. Pencere başına kayıt sayısının 1'e düştüğü durumlar yalnızca koşuların başındaki ve sonundaki yarım pencerelerde görülmüştür. Bu sonuçlar, deneyler boyunca veri akışında kopma yaşanmadığını göstermektedir.

**Uçtan uca gecikme** (SUMO'da verinin üretilmesinden planın SUMO'da uygulanmasına kadar, gerçek zaman):

| Senaryo | Uygulanan komut | Ortalama (sn) | Medyan (sn) | p95 (sn) | Maks. (sn) | Karar → uygulama (ms) |
|---|---|---|---|---|---|---|
| Normal | 10 | 9.16 | 7.50 | 17.73 | 24.21 | 128 |
| S1 | 28 | 7.84 | 7.40 | 10.13 | 20.82 | 127 |
| S2 | 38 | 7.98 | 7.61 | 9.85 | 21.60 | 116 |
| **Toplam** | **76** | **8.08** | | | | |

**İşlenen kayıt/saniye ve akış sürekliliği:**

| Senaryo | Pencere sayısı | İşlenen kayıt | Kayıt/sn | Spark gecikmesi (ms) |
|---|---|---|---|---|
| Normal | 3381 | 33711 | 15 | 6100 |
| S1 | 3381 | 33720 | 15 | 5800 |
| S2 | 3345 | 33402 | 15 | 5992 |

---

## 8. Tartışma

### 8.1 Sonuçların yorumu

Adaptif kontrolün yoğun senaryolarda işe yaramasının temel nedeni, sıkışmanın her iki senaryoda da belirli
bir kavşağın ana yolunda yoğunlaşmasıdır. `high_main` planı aynı 90 sn'lik döngüde ana yola 39 sn yerine
57 sn yeşil vererek bu yöndeki yeşil süreyi yaklaşık %46 artırmaktadır. Bunun bir bedeli vardır:
S2'de Kasadar Sokak'tan alt kavşağa gelen araçların beklemesi 33,1 sn'den 43,3 sn'ye çıkmıştır (yaklaşık %31
artış). Bu grup koşu başına ortalama 2139 aracın 137'si olduğu için toplam sonuç yine belirgin biçimde olumludur. İyileşmenin S2'de (%38,3) S1'e (%12,1) göre çok daha büyük
olması da bununla açıklanabilir: S2'de sorun tek bir kavşakta (alt) kapasitenin düşmesidir ve bu kavşağın ana
yoluna verilen ek yeşil sorunu doğrudan hedefler. S1'de ise ek talep iki kavşağa dağılmakta ve Bağdat
Caddesi'nin üç şeritli olduğu sağ kavşak zaten belirgin biçimde sıkışmadığı için iyileşmenin büyük kısmı
üst kavşaktan gelmektedir.

Normal senaryoda iki yöntem arasında anlamlı bir fark yoktur (tüm metriklerde değişim ±%2'nin içinde).
Kuyruklar çoğunlukla eşiklerin altında kaldığı için karar servisi koşu başına ortalama yalnızca 3 kez plan
değiştirmiştir (3 koşuda toplam 10). Bu, eşiklerin normal trafiğin p95 değerinin üzerine konmasının amacına
ulaştığını göstermektedir: sistem gereksiz müdahale etmemekte ve normal trafikte zarar vermemektedir.

Adaptif kontrol ortalamaların yanında değişkenliği de azaltmıştır. S2'de seyahat süresinin seed'ler
arasındaki standart sapması 8,84 sn'den 1,38 sn'ye, maksimum kuyruğunki 59,2 m'den 15,5 m'ye düşmüştür.
Sabit kontrolde sıkışmanın büyüklüğü araçların geliş sırasındaki rastgeleliğe çok duyarlıyken, adaptif
kontrol kuyruk büyüdükçe müdahale ettiği için sonuç trafikten trafiğe daha az değişmekte, yani trafik daha
öngörülebilir hale gelmektedir.

### 8.2 Throughput'un değişmemesi

Throughput iki yöntemde aynı çıkmıştır (farklar %0,1'in altında). Bunun nedeni, ağa giren araç sayısının
yalnızca senaryoya ve seed'e bağlı olması ve iki yöntemde de aynı olmasıdır. Ağ hiçbir koşuda tamamen
kilitlenmediği için sabit kontrolde de araçların neredeyse tamamı yolculuğunu talep süresi içinde
tamamlamaktadır. Dolayısıyla adaptif kontrol ağdan **daha fazla** araç geçirmemekte, **aynı araçları daha az
bekleterek** geçirmektedir; bu fark bekleme, kuyruk ve seyahat süresi metriklerinde görülmektedir.
Throughput'un iki yöntemi ayırt edebilmesi için talebin ağ kapasitesini aştığı ve sabit kontrolde
araçların ağa giremediği (aşırı doygun) bir senaryo gerekirdi.

### 8.3 Plan salınımı

S2'de alt kavşakta plan, yoğunluk dönemi boyunca yaklaşık 200 sn aralıklarla `high_main` ile `fixed` arasında
gidip gelmektedir (S2'nin 3 koşusunda toplam 38 plan değişikliği). Mekanizma şöyledir: `high_main` devreye
girince ana yoldaki kuyruk hızla erimekte, pencere ortalaması art arda 3 pencere düşük eşikte (`low_max` = 5)
veya altında kalınca ve 180 sn'lik minimum aralık dolunca plan `fixed`'e dönmektedir; ek talep sürdüğü için kuyruk kısa sürede
yeniden birikmekte ve döngü tekrarlanmaktadır. Bu durum Şekil 4'teki adaptif eğrinin iniş çıkışlarında da
görülmektedir.

Geçişlerin her biri tanımlı kurallara uygundur ve bir hata değildir; ancak kuralların talebin **sürdüğünü**
değil yalnızca **kuyruğun anlık durumunu** gördüğünü göstermektedir. Eşik analizinde (5.2) minimum kontrol
aralığının 60 sn'den 180 sn'ye çıkarılması plan değişikliği sayısını yaklaşık yarıya indirmiştir; yani
minimum aralık salınımı sınırlamakta ama tamamen önlememektedir. Salınım, araçların her geçişte kısa bir
süre daha düşük yeşille karşılaşmasına yol açtığı için elde edilen iyileşmenin bir kısmını da tüketmektedir.

### 8.4 Gecikme ve gerçek zamanlılık

Ölçülen uçtan uca gecikme ortalama 8,1 sn'dir (medyan ≈ 7,5 sn). Simülasyon 5 kat hızda çalıştığı için bu
süre simülasyonda yaklaşık 40 sn'ye karşılık gelmektedir. Gecikmenin büyük kısmı (≈ 6 sn) Spark'ın bir
pencereyi kapatmak için beklediği süreden gelmekte, kararın SUMO'da uygulanması ise yalnızca ≈ 120 ms
sürmektedir; yani darboğaz iletim değil, pencere tabanlı toplamadır.

Bu gecikme sinyal kontrolü için kabul edilebilir düzeydedir. Bir sinyal döngüsü 90 sn sürmekte ve karar
zaten art arda 3 pencere (simülasyonda 30 sn) beklenerek verilmektedir; sıkışmalar ise 20–30 dakika
sürmektedir. 40 sn'lik ek gecikme sistemin tepkisini yarım döngüden az geciktirmekte ve Şekil 4'te
görüldüğü gibi sıkışmanın büyük kısmında devreye girmesini engellememektedir.

Pencere süresi bir denge sorunudur. Pencere kısaltılırsa gecikme azalır ancak gösterge, ışığın kırmızı ve
yeşil olduğu anlar arasındaki doğal dalgalanmadan daha çok etkilenir ve gereksiz plan değişikliği riski
artar. Pencere uzatılırsa gösterge daha kararlı olur ama sistem daha geç tepki verir. Ardışık pencere koşulu
ve histerezis, kısa pencerenin gürültüsünü dengelemek için kullanılmıştır.

### 8.5 Sınırlılıklar ve geliştirme önerileri

**Sınırlılıklar:**
- **Sentetik talep:** Trafik talebi gerçek sayım verisine değil, kontrollü olarak belirlenmiş araç/saat
  değerlerine dayanmaktadır. Sonuçlar mutlak değerler olarak değil, iki yöntemin aynı koşullardaki
  karşılaştırması olarak yorumlanmalıdır.
- **Yalnızca otomobil trafiği:** Yayalar, toplu taşıma ve iskeleye bağlı yaya/araç dalgaları modellenmemiştir.
- **Temel planın seçimi:** Sabit plan (`fixed`) ana ve yan yola eşit yeşil vermektedir. Ana yolların daha fazla
  trafik taşıdığı düşünüldüğünde, ortalama talebe göre ayarlanmış daha güçlü bir sabit plan farkı bir miktar
  daraltabilirdi; raporlanan iyileşmenin bir kısmı temel planın bu özelliğinden kaynaklanıyor olabilir.
- **Sınırlı kontrol seçenekleri:** Karar servisi yalnızca iki plan (`fixed` ve `high_main`) arasında geçiş
  yapmakta ve tek bir göstergeye (pencere ortalama kuyruğu) bakmaktadır.
- **Sınırlı örnek sayısı:** Her senaryo 3 seed ile koşturulmuştur; standart sapmalar küçük olsa da daha fazla
  tekrar istatistiksel güveni artırırdı.
- **Hızlandırılmış simülasyon:** Sistem 5 kat hızda çalıştırılmıştır; gerçek zamanlı (1x) çalışmada pencere
  ve gecikme değerleri buna göre ölçeklenecektir.

**Geliştirme önerileri:**
- Salınımı azaltmak için `fixed`'e dönüşte daha uzun bekleme ya da daha düşük bir `low_max` eşiği kullanılması.
- Yan yol yoğunluğu için tanımlı `high_side` planının da karar kurallarına eklenmesi.
- Kararlarda kuyruk ile birlikte bekleme süresi ve doluluk gibi birden fazla göstergenin kullanılması.
- Birbirine yakın kavşaklar arasında koordinasyon (yeşil dalga, offset ayarı) yapılması.
- Ortalama talebe göre optimize edilmiş bir sabit planla ek karşılaştırma yapılması.

### 8.6 Sonuç

Geliştirilen sistem SUMO, Kafka, Spark Structured Streaming, karar servisi, ClickHouse ve Grafana
bileşenleriyle uçtan uca çalışmakta ve tek bir `docker compose` komutuyla başlatılabilmektedir. Eşik tabanlı
adaptif kontrol, yoğunluk ve bozulma senaryolarında araç başına bekleme süresini %12–38, ortalama kuyruğu
%12–45 azaltırken normal trafikte sabit kontrolle aynı sonucu vermiştir. Sonuçlar, makine öğrenmesi
kullanmadan, açık ve yorumlanabilir kurallarla da gerçek zamanlı veriye dayalı etkili bir sinyal kontrolü
yapılabileceğini göstermektedir.

---

## 9. Kurulum ve çalıştırma

### Gereksinimler

- **Docker Desktop** (Docker Compose v2 ile). Windows'ta WSL 2 altyapısı önerilir.
- İlk çalıştırmada **internet bağlantısı**: Docker imajları, SUMO Python paketi ve Spark'ın Kafka
  bağlayıcısı indirilir. İlk kurulum internet hızına göre 15–30 dakika sürebilir; sonraki
  çalıştırmalar birkaç dakikada açılır.
- En az 8 GB RAM ve ~6 GB boş disk alanı önerilir.
- Yalnızca deney ve analiz scriptleri için: **Python 3.10+** (adaptif deney scripti ek paket gerektirmez;
  analiz scriptlerinin gereksinimleri aşağıdaki ilgili bölümde belirtilmiştir).

### Hızlı başlangıç (tek komut)

1. Docker Desktop'u açın ve motorun çalıştığından emin olun (*Engine running*).
2. Depoyu indirin ve klasöre girin:
   ```
   git clone https://github.com/Sevde-762/adaptif-trafik-sinyal.git
   cd adaptif-trafik-sinyal
   ```
3. Tüm sistemi başlatın:
   ```
   docker compose up
   ```

Bu komut tüm servisleri başlatır. `sumo-bridge`, Spark'ın hazır olması için 60 saniye bekler ve
ardından **normal** senaryoyu adaptif kontrolle (başlangıç planı `fixed`) 5 kat hızda çalıştırır.

4. Gösterge panelini açın: **http://localhost:3000**
   - Kullanıcı adı / şifre: `admin` / `admin`
   - Pano: **Dashboards → Adaptif Trafik Sinyal Kontrolu - Bostanci**

Panoda üç kavşağın anlık kuyruğu ve aktif planı, kuyruk ve bekleme grafikleri, sinyal planı zaman
çizelgesi, karar tablosu, uçtan uca gecikme ve Spark'ın işlediği kayıt/saniye görülür.

Durdurmak için: `Ctrl + C`, ardından
```
docker compose down
```
Kayıtlı ClickHouse ve Grafana verilerini de silmek için: `docker compose down -v`

### Başka bir senaryo veya seed ile çalıştırma

Ana servisler açıkken (`docker compose up -d kafka spark decision-service clickhouse grafana`)
köprüyü istenen ayarlarla tek seferlik çalıştırmak için:

```
docker compose run --rm -e SUMO_CONFIG=sumo/scenarios/s2_cetinemec_closure.sumocfg -e SEED=2 -e RUN_ID=deneme_s2_seed2 -e START_DELAY_S=0 sumo-bridge
```

Senaryo dosyaları:

| Senaryo | Dosya | Açıklama |
|---|---|---|
| Normal | `sumo/scenarios/normal.sumocfg` | Normal trafik talebi |
| S1 | `sumo/scenarios/s1_bagdat_surge.sumocfg` | Bağdat Caddesi'nde ani talep artışı |
| S2 | `sumo/scenarios/s2_cetinemec_closure.sumocfg` | Çetin Emeç Bulvarı'nda talep artışı ve şerit kapanması |

SUMO çıktıları (`tripinfos`, `stats`, `queue`) `results/<RUN_ID>_` önekiyle kaydedilir.

### Sık karşılaşılan sorunlar

| Sorun | Çözüm |
|---|---|
| `failed to connect to the docker API` | Docker Desktop açık değil; açıp *Engine running* yazısını bekleyin. |
| İlk `docker compose up` çok uzun sürüyor | İmajlar ve paketler indiriliyor; yalnızca ilk seferde olur. |
| Grafana panelleri boş | Köprü 60 sn bekledikten sonra veri göndermeye başlar; zaman aralığını "Last 15 minutes" yapın. |
| `port is already allocated` | 3000 veya 9092 portunu kullanan başka bir program kapatılmalıdır. |
| Deney sırasında koşu durdu | Bilgisayar uyku moduna geçmiş olabilir; güç ayarlarından uyku modunu kapatın. |
| Kurulum `ReadTimeoutError` ile duruyor | İnternet bağlantısı yavaş; SUMO paketleri (~160 MB) indirilirken zaman aşımı oluşmuştur. Komutu yeniden çalıştırın veya daha hızlı bir bağlantı kullanın. |
| `libFOX ... cannot open shared object file` | Eski bir `bridge/Dockerfile` kullanılıyor; `sumo-data==1.29.0` sabitlenmiş güncel sürümle `docker compose build --no-cache sumo-bridge` çalıştırın. |
| Spark "Current batch is falling behind" uyarısı | Bilgisayar yavaşsa Spark bir pencereyi tetikleme aralığından (1 sn) uzun sürede işler; veri kaybı olmaz, yalnızca gecikme biraz artar. Normaldir. |

## 10. Deneyleri yeniden üretme

### Adaptif koşular

3 senaryo × 3 seed = 9 adaptif koşuyu sırayla çalıştırır (yaklaşık 2 saat):

```
python experiments/run_adaptive.py
```

Script önce ana servisleri başlatır, her koşudan önce karar servisinin durumunu sıfırlar ve
koşuları `results/adaptive_<senaryo>_seed<N>_*.xml` adlarıyla kaydeder. Koşu kaydı:
`results/adaptive_runs_log.csv`.

Seçenekler (örnek: kısa bir deneme koşusu, ~4 dakika):

```
python experiments/run_adaptive.py --scenarios s2 --seeds 1 --max-steps 600 --prefix test_adaptive
```

| Seçenek | Varsayılan | Açıklama |
|---|---|---|
| `--scenarios` | `normal s1 s2` | Çalıştırılacak senaryolar |
| `--seeds` | `1 2 3` | Rastgele tohumlar |
| `--max-steps` | `4200` | Simülasyon süresi (sn) |
| `--prefix` | `adaptive` | Çıktı dosyası öneki |
| `--warmup` | `60` | Spark'ın hazırlanması için bekleme (sn) |

Koşular sırasında bilgisayarın uyku moduna geçmemesi gerekir.

### Sabit zamanlı koşular, analiz ve grafikler

Bu scriptler Docker gerektirmez; doğrudan bilgisayarda çalışır.

**Gereksinimler:** SUMO 1.29.0 (kurulumda `SUMO_HOME` ayarlanmış ve `sumo` PATH'te), Python 3.10+ ve
şu paketler:

```
pip install pandas matplotlib numpy traci==1.29.0
```

Komutlar repo kök klasöründe çalıştırılır. Ayarlar (senaryolar, seed'ler, çıktı klasörü, kavşak yolları)
`analysis/experiment_config.json` dosyasındadır.

1. **Sabit zamanlı koşular** (3 senaryo × 3 seed = 9 koşu, birkaç dakika):
   ```
   python analysis/run_experiments.py
   ```
   Her senaryodan önce üç kavşağın `fixed` planıyla başladığı TraCI ile kontrol edilir. Çıktılar
   `results/fixed_<senaryo>_seed<N>_{tripinfos,stats,queue}.xml` adlarıyla, koşu kaydı
   `results/fixed_run_log.csv` dosyasına yazılır. Tek koşu için: `--scenarios s1 --seeds 2`.

2. **Analiz** (sabit ve adaptif çıktılar `results/` klasöründe olmalıdır):
   ```
   python analysis/analyze_results.py
   ```
   `results/` klasörüne şunları yazar: `summary_runs.csv` (her koşunun metrikleri), `summary_mean.csv`
   (3 seed ortalaması ve standart sapma), `queue_per_tls.csv` (kavşak bazında kuyruk) ve
   `comparison.csv` (sabit → adaptif yüzde değişim).

3. **Grafikler ve tablolar:**
   ```
   python analysis/make_figures.py
   ```
   `report/figures/` klasörüne 5 grafiği (`fig1`–`fig5`) ve sonuç tablolarını (`tablolar.md`) üretir.

Eşik analizinin ayrıntıları `analysis/esik_analizi.md`, önerilen karar ayarları
`analysis/config_onerisi.json` dosyasındadır.

## 11. Yapılandırma ve başka bir ağla kullanma

### Yapılandırma

Ayarlar kod içine gömülü değildir; aşağıdaki dosyalardan okunur.

#### `.env` (Docker Compose bu dosyayı otomatik okur)

| Değişken | Varsayılan | Açıklama |
|---|---|---|
| `SPEED_FACTOR` | `5` | Simülasyon hızı (gerçek zamana göre) |
| `WINDOW_DURATION` | `2 seconds` | Spark pencere süresi (gerçek zaman) |
| `WATERMARK_DELAY` | `1 second` | Geç gelen veri toleransı |
| `TRIGGER_INTERVAL` | `1 second` | Spark tetikleme aralığı |
| `TOPIC_RAW`, `TOPIC_METRICS`, `TOPIC_COMMANDS`, `TOPIC_APPLIED` | | Kafka topic adları |
| `SUMO_CONFIG` | `sumo/scenarios/normal.sumocfg` | `docker compose up` ile çalışan senaryo |
| `SEED` | `1` | Rastgele tohum |
| `MAX_STEPS` | `4200` | Simülasyon süresi (sn) |
| `INITIAL_PROGRAM` | `fixed` | Kavşakların başlangıç planı |
| `RUN_ID` | `test_demo_normal` | Çıktı dosyası öneki |
| `BRIDGE_START_DELAY_S` | `60` | Köprünün başlamadan önce beklediği süre |
| `CLICKHOUSE_*`, `GRAFANA_ADMIN_*` | | Yerel demo kullanıcı bilgileri |

**Not:** Spark penceresi simülasyonda 10 saniyeye karşılık gelecek şekilde ayarlanmıştır
(10 sn / SPEED_FACTOR). `SPEED_FACTOR` değiştirilirse `WINDOW_DURATION` da buna göre değiştirilmelidir.

#### `decision/config.json` (karar kuralları)

| Parametre | Varsayılan | Açıklama |
|---|---|---|
| `metric` | `avg_queue_length` | Kararda kullanılan gösterge (pencere ortalama kuyruğu, araç) |
| `low_max` | 3 | Bu değer ve altı: düşük yoğunluk |
| `high_enter` | 8 | Bu değer ve üstü: yüksek yoğunluğa giriş |
| `high_exit` | 5 | Yüksek yoğunluktan çıkış eşiği (histerezis) |
| `consecutive_windows` | 3 | Plan değişikliği için gereken ardışık pencere sayısı |
| `min_control_interval_s` | 180 | İki plan değişikliği arasındaki en kısa süre (simülasyon sn) |
| `program_normal` / `program_high` | `fixed` / `high_main` | Kullanılan sinyal planları |

`overrides` bölümünde kavşak bazında farklı eşikler tanımlanabilir.

#### Diğer dosyalar

| Dosya | İçerik |
|---|---|
| `bridge/measure_edges.json` | Kavşak başına, kavşağa girişteki kısa yollara ek olarak ölçülecek yaklaşım yolları |
| `sumo/tls/signal_plans.add.xml` | Sinyal planları (`fixed`, `high_main`, `high_side`) |

### Başka bir trafik ağıyla kullanma

Sistem belirli kavşaklara bağlı değildir; köprü sinyalize kavşakları ağdan otomatik bulur.
Farklı bir ağ için:

1. **Ağ ve talep:** OSM Web Wizard veya `netconvert` ile yeni `.net.xml` oluşturun; rota dosyalarını
   ve `tripinfo`, `statistic`, `queue` çıktıları tanımlı bir `.sumocfg` hazırlayın.
2. **Sinyal planları:** Her kavşak için aynı program kimlikleriyle (`fixed`, `high_main`) planları
   bir additional dosyasında tanımlayın ve `.sumocfg`'ye ekleyin.
3. **Ölçüm yolları:** `bridge/measure_edges.json` dosyasına yeni kavşak kimliklerini ve ek ölçüm
   yollarını yazın (gerekmiyorsa boş bırakılabilir; kavşağa doğrudan giren şeritler her zaman ölçülür).
4. **Eşikler:** Gerekirse `decision/config.json` içinde `overrides` bölümünü yeni kavşak
   kimlikleriyle güncelleyin.
5. **Pano:** `grafana/dashboards/trafik.json` içindeki kavşak kimliklerini değiştirin.
6. `.env` içinde `SUMO_CONFIG` değerini yeni dosyaya yönlendirin ve `docker compose up` çalıştırın.

### Klasör yapısı

```
├── docker-compose.yml        Tüm servislerin tanımı
├── .env                      Yapılandırma
├── bridge/                   SUMO-Kafka köprüsü (Dockerfile, sumo_bridge.py, measure_edges.json)
├── spark/app/                Spark Structured Streaming işi (stream_job.py)
├── decision/                 Karar servisi (Dockerfile, decision_service.py, config.json)
├── clickhouse/init/          ClickHouse tablo ve materialized view tanımları
├── grafana/                  Veri kaynağı, pano tanımı ve provisioning dosyaları
├── sumo/                     Ağ, senaryolar ve sinyal planları
├── experiments/              Adaptif deney scripti
├── analysis/                 Eşik analizi, sabit koşu, analiz ve grafik scriptleri
├── results/                  Koşu çıktıları, koşu kayıtları ve sistem metrikleri
└── report/                   Rapor grafikleri ve tabloları
```

## 12. Kullanılan araçlar, kütüphaneler ve veri kaynakları

| Araç / Kütüphane | Sürüm | Kullanım |
|---|---|---|
| SUMO (`eclipse-sumo`, `traci`) | 1.29.0 | Mikroskobik trafik simülasyonu ve TraCI kontrolü |
| OpenStreetMap | | Gerçek yol geometrisi (OSM Web Wizard ile) |
| Apache Kafka | 3.9.0 | Gerçek zamanlı veri akışı |
| `kafka-python` | | Python Kafka istemcisi |
| Apache Spark Structured Streaming | 3.5.3 | Pencere tabanlı akış analizi |
| `spark-sql-kafka-0-10` | 3.5.3 | Spark-Kafka bağlayıcısı |
| ClickHouse | 24.8 | Analitik / zaman serisi saklama |
| Grafana + `grafana-clickhouse-datasource` | 11.3.0 | Gerçek zamanlı gösterge paneli |
| Docker Compose | | Servis orkestrasyonu |

Veri kaynakları: Yol geometrisi OpenStreetMap'ten alınmıştır (© OpenStreetMap katkıcıları, ODbL).
Trafik talebi gerçek sayım verisi yerine kontrollü ve tekrarlanabilir biçimde sentetik olarak üretilmiştir.
