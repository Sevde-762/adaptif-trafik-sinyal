# sumo-bridge konteyneri: SUMO'yu TraCI ile calistirir, veriyi Kafka'ya gonderir
FROM python:3.11-slim

WORKDIR /app

# SUMO (ekransiz), TraCI ve Kafka kutuphaneleri
# Surum, bilgisayardaki SUMO ile ayni: 1.29.0
# sumo-data da 1.29.0'a sabitlenir: 19.12.2026'da yayinlanan sumo-data 1.29.0.1,
# eclipse-sumo 1.29.0'in aradigi libFOX dosyasini farkli adla getiriyor ve SUMO acilmiyor.
# Yavas baglantilarda kurulumun yarida kalmamasi icin zaman asimi ve yeniden deneme eklendi.
RUN pip install --no-cache-dir --default-timeout=300 --retries 10 \
    eclipse-sumo==1.29.0 sumo-data==1.29.0 traci==1.29.0 kafka-python

# SUMO'nun ihtiyac duydugu sistem kutuphaneleri (ldd ile tespit edildi)
# Bu satir pip'in ALTINDA: boylece pip adimi onbellekten gelir, yeniden indirilmez
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

ENV SUMO_BINARY=sumo

CMD ["python", "-u", "bridge/sumo_bridge.py"]