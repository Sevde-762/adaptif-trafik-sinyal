# Karar servisi konteyneri
FROM python:3.11-slim

WORKDIR /app

# Gerekli Python kütüphanesi
RUN pip install --no-cache-dir kafka-python

# Kod ve ayar dosyaları
COPY decision_service.py config.json ./decision/

# Ayar dosyasının konteyner içindeki yeri
ENV DECISION_CONFIG=decision/config.json

# -u: çıktıları bekletmeden yaz (docker logs'ta hemen görünsün)
CMD ["python", "-u", "decision/decision_service.py"]