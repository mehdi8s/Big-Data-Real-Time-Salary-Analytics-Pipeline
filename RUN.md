# Projeyi Çalıştırma Adımları

> **Not**: Uygulamanın nasıl çalıştığını ve amacını öğrenmek için [README.md](README.md) dosyasına bakın.

## Ön Gereksinimler

- Python 3.8+ (`python3 --version` ile kontrol edin)
- Kafka 3.7.2 (kurulu olmalı, Kafka kurulum yolunu aşağıdaki komutlarda güncelleyin)
- Spark 3.5.0 (kurulu ve PATH'te olmalı, `spark-submit --version` ile kontrol edin)
- MySQL Server (kurulu ve çalışıyor olmalı)

## 1. MySQL Kurulumu ve Veritabanını Oluşturun

**MySQL Kurulu Değilse:**
```bash
sudo apt update
sudo apt install -y mysql-server mysql-client
sudo systemctl start mysql
sudo systemctl enable mysql
```

**MySQL Servisini Kontrol Edin:**
```bash
sudo systemctl status mysql
```

**Veritabanını Oluşturun:**

Proje klasörüne gidin ve SQL dosyasını çalıştırın:
```bash
cd <proje-klasörü-yolu>
mysql -u root -p < create_database.sql
```

Veya proje klasörü içindeyken:
```bash
mysql -u root -p < create_database.sql
```

**Not:** İlk kurulumda şifre sorulmayabilir. Şifre sorulursa, MySQL root şifrenizi girin.

## 2. config.py Dosyasını Güncelleyin

`config.py` dosyasında veritabanı şifresini güncelleyin:
```python
DB_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "database": "salary_analysis",
    "user": "root",
    "password": "your_password"  # Kendi şifrenizi girin
}
```

## 3. Python Bağımlılıklarını Yükleyin

Proje klasörüne gidin ve bağımlılıkları yükleyin:
```bash
cd <proje-klasörü-yolu>
pip3 install -r requirements.txt
```

## 4. Kafka'yı Başlatın

**Kafka Kurulum Yolunu Belirleyin:**

Kafka'nın kurulu olduğu yolu bulun. Genellikle şu konumlarda olabilir:
- `/opt/kafka/kafka_2.13-3.7.2/`
- `~/kafka/kafka_2.13-3.7.2/`
- `/usr/local/kafka/kafka_2.13-3.7.2/`

Kafka yolunu bulmak için:
```bash
find /opt /usr/local ~ -name "kafka-server-start.sh" 2>/dev/null
```

**Terminal 1 - Zookeeper:**

Kafka kurulum yolunuzu `<KAFKA_YOLU>` ile değiştirin:
```bash
<KAFKA_YOLU>/bin/zookeeper-server-start.sh <KAFKA_YOLU>/config/zookeeper.properties
```

Örnek:
```bash
/opt/kafka/kafka_2.13-3.7.2/bin/zookeeper-server-start.sh /opt/kafka/kafka_2.13-3.7.2/config/zookeeper.properties
```

**Terminal 2 - Kafka Server:**

Yeni bir terminal açın ve Kafka Server'ı başlatın:
```bash
<KAFKA_YOLU>/bin/kafka-server-start.sh <KAFKA_YOLU>/config/server.properties
```

Örnek:
```bash
/opt/kafka/kafka_2.13-3.7.2/bin/kafka-server-start.sh /opt/kafka/kafka_2.13-3.7.2/config/server.properties
```

**Terminal 3 - Topic Oluştur:**

Yeni bir terminal açın ve topic oluşturun:
```bash
<KAFKA_YOLU>/bin/kafka-topics.sh --create --topic salary-data --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

**Topic Kontrolü:**
```bash
<KAFKA_YOLU>/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

## 5. Uygulamaları Çalıştırın

**Önemli**: Tüm uygulamaları proje klasörü içinden çalıştırın.

**Terminal 4 - Spark Streaming:**

Proje klasörüne gidin ve Spark Streaming'i başlatın:
```bash
cd <proje-klasörü-yolu>
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_streaming.py
```

**Terminal 5 - Kafka Producer:**

Yeni bir terminal açın, proje klasörüne gidin ve Kafka Producer'ı çalıştırın:
```bash
cd <proje-klasörü-yolu>
python3 kafka_producer.py
```

**Terminal 6 - Flask Web App:**

Yeni bir terminal açın, proje klasörüne gidin ve Flask uygulamasını başlatın:
```bash
cd <proje-klasörü-yolu>
python3 flask_app.py
```

## 6. Web Arayüzüne Erişin

Tarayıcınızda açın:
```
http://localhost:5000
```
## Durdurma

Servisleri aşağıdaki sırayla durdurun:
1. Kafka Producer: Otomatik tamamlanır veya `Ctrl+C`
2. Spark Streaming: `Ctrl+C`
3. Flask App: `Ctrl+C`
4. Kafka Server: `Ctrl+C` (Terminal 2)
5. Zookeeper: `Ctrl+C` (Terminal 1)

## Hata Giderme

**Kafka bağlantı hatası:**
- Zookeeper ve Kafka Server'ın çalıştığından emin olun
- Port 9092'nin kullanılabilir olduğunu kontrol edin: `netstat -tuln | grep 9092`
- Kafka loglarını kontrol edin

**Veritabanı bağlantı hatası:**
- MySQL servisinin çalıştığını kontrol edin: `sudo systemctl status mysql`
- `config.py` dosyasındaki bilgilerin doğru olduğunu kontrol edin
- Veritabanının oluşturulduğunu kontrol edin: `mysql -u root -p -e "SHOW DATABASES;"`

**Spark Streaming hatası:**
- Kafka topic'inin oluşturulduğunu kontrol edin
- Checkpoint klasörünün yazılabilir olduğunu kontrol edin: `sudo chmod 777 /tmp/spark-checkpoint`
- Spark loglarını kontrol edin

**Port çakışması:**
- Port 5000 (Flask): `lsof -i :5000` veya `netstat -tuln | grep 5000`
- Port 9092 (Kafka): `lsof -i :9092` veya `netstat -tuln | grep 9092`
- Port 3306 (MySQL): `lsof -i :3306` veya `netstat -tuln | grep 3306`

**CSV dosyası bulunamadı:**
- `data/Dataset salary 2024.csv` dosyasının proje klasöründe olduğundan emin olun
- `config.py` dosyasındaki `CSV_FILE_PATH` ayarını kontrol edin

