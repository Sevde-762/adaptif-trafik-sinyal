# sumo-bridge konteyneri: ekransız SUMO + TraCI + Kafka
FROM python:3.11-slim

WORKDIR /app

# SUMO (ekransız), TraCI ve Kafka kütüphaneleri
# Sürüm, bilgisayardaki SUMO ile aynı: 1.29.0
RUN pip install --no-cache-dir eclipse-sumo==1.29.0 traci==1.29.0 kafka-python

# SUMO'nun ihtiyaç duyduğu sistem kütüphaneleri (ldd ile tespit edildi)
# Bu satır pip'in ALTINDA: böylece pip adımı önbellekten gelir, yeniden indirilmez
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

# Konteynerde ekran olmadığı için sumo-gui değil sumo kullanılır
ENV SUMO_BINARY=sumo

# Kod, senaryolar ve sonuç klasörü docker-compose ile bağlanır (volume)
CMD ["python", "-u", "bridge/sumo_bridge.py"]