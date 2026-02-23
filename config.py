# Konfigürasyon Dosyası

# Kafka Ayarları
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "salary-data"

# Veritabanı Ayarları (MySQL)
DB_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "database": "salary_analysis",
    "user": "root",
    "password": "123456" 
}

# Spark Ayarları
SPARK_APP_NAME = "RealTimeSalaryAnalysis"
SPARK_CHECKPOINT_LOCATION = "/tmp/spark-checkpoint"

# CSV Dosyası Yolu (Kaggle veri seti veya dönüştürülmüş dosya)
CSV_FILE_PATH = "data/Dataset salary 2024.csv"

# Flask Ayarları
FLASK_HOST = "0.0.0.0"
FLASK_PORT = 5000
FLASK_DEBUG = True

