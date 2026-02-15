FROM python:3.9-slim

# Çalışma klasörünü ayarla
WORKDIR /app

# Gereksinimleri yükle
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Kodları kopyala
COPY . .

# Veritabanı klasörü oluştur (SQLite için)
RUN mkdir -p /data

# Uygulamayı başlat
CMD ["gunicorn", "--workers=1", "--threads=4", "--bind=0.0.0.0:8080", "app:server"]