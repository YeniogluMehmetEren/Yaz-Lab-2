# Gerçek Zamanlı Trafik Akış Analizi ve Adaptif Sinyal Kontrol Sistemi

SUMO üzerinde gerçek zamanlı trafik verisi üreten, Apache Kafka, Spark Structured Streaming ve ClickHouse hattıyla akan veriyi işleyen, Grafana ile görselleştiren ve eşik tabanlı adaptif trafik ışığı kontrolü uygulayan simülasyon sistemidir.

## Sistem Mimarisi ve Katman Ayrımı

1. **Simülasyon ve Kontrol Katmanı**: SUMO/TraCI üzerinden kavşak verilerini (kuyruk uzunluğu, ortalama hız, bekleme süresi, doluluk oranı, seyahat süresi, duruş sayısı) üretir. Kontrol kararları doğrudan Spark içinde değil, bu katmanda threshold + hysteresis mantığıyla uygulanır.
2. **Mesaj Kuyruğu**: Ham trafik olayları düşük gecikmeyle taşınır.
3. **Gerçek Zamanlı Akış İşleme**: 10 saniyelik zaman pencereleri ile ortalama kuyruk, hız, bekleme süresi, doluluk ve aktif sinyal planını hesaplar; yoğunluk seviyesini (DUSUK, ORTA, YUKSEK) sınıflandırır.
4. **Analitik Veri Tabanı**: İşlenen metrikleri tabloda zaman serisi olarak saklar ve uçtan uca gecikmeyi kaydeder.
5. **Görselleştirme**: Kavşak bazlı anlık durum tablosu, doluluk oranı grafiği ve sinyal planı değişim zaman çizelgesini sunar.

## Kurulum ve Çalıştırma

Kafka, Spark, ClickHouse ve Grafana konteynerlerini başlatın:

`docker compose up -d`

Servislerin hazır olduğunu doğrulayın:
* **Grafana**: `http://localhost:3000`
* **ClickHouse HTTP**: `http://localhost:8123`
* **Kafka**: `localhost:9092`

Adaptif modda simülasyonu başlatıp Kafka üzerinden canlı akışı izlemek için:

`python traffic_controller.py --mode adaptive --scale 2.0 --seed 42 --kafka --delay 0.2`

Daha yoğun trafik senaryosu için --scale değerini 8.0 veya 18.0 olarak güncelleyebilirsiniz.

## Deneysel Tasarım ve Karşılaştırma

Sistem, 3 farklı trafik yoğunluğu (2.0x, 8.0x, 18.0x), 2 kontrol modu (fixed, adaptive) ve 3 farklı rastgele tohum olmak üzere toplam 18 koşum üzerinden değerlendirilmiştir.

### Özet Performans Sonuçları (3 Seed Ortalaması)

| Senaryo | Mod | Ort. Kuyruk (araç) | Ort. Bekleme (sn) | Ort. Hız (km/h) | Ort. Doluluk (%) |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **2.0x (Normal)** | Fixed | 0.29 | 4.23 | 67.84 | 0.01 |
| **2.0x (Normal)** | Adaptive | **0.02** | **0.09** | **81.20** | **0.00** |
| **8.0x (Yoğun)** | Fixed | 1.23 | 19.64 | 54.55 | 0.05 |
| **8.0x (Yoğun)** | Adaptive | **0.07** | **0.41** | **74.38** | **0.01** |
| **18.0x (Çok Yoğun)** | Fixed | 6.93 | 484.17 | 24.30 | 0.17 |
| **18.0x (Çok Yoğun)** | Adaptive | **2.83** | **97.01** | **49.82** | **0.10** |

## Kullanılan Araç ve Kütüphaneler

* **Simülasyon**: SUMO, TraCI, OpenStreetMap
* **Veri Akışı ve İşleme**: Apache Kafka, PySpark
* **Veri Tabanı ve Görselleştirme**: ClickHouse, Grafana
