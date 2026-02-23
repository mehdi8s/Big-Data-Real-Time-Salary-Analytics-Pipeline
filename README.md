# Gerçek Zamanlı Maaş Analizi Pipeline

## Proje Amacı

Bu proje, büyük veri teknolojileri kullanarak maaş verilerini gerçek zamanlı olarak analiz eden bir pipeline sistemidir. CSV formatındaki maaş verilerini Kafka üzerinden alır, Spark Streaming ile analiz eder ve sonuçları web arayüzünde görselleştirir.

## Kullanılan Teknolojiler

- **Kafka**: Veri akışı ve mesaj kuyruğu yönetimi
- **Spark Streaming**: Gerçek zamanlı veri işleme ve analiz
- **MySQL**: Analiz sonuçlarının saklanması
- **Flask**: Web arayüzü ve API
- **Python**: Tüm uygulamaların geliştirildiği programlama dili

## Uygulama Nasıl Çalışır?

### Veri Akışı

```
CSV Dosyası (Maaş Verileri)
    ↓
Kafka Producer
    ↓ (Veriler JSON formatında Kafka'ya gönderilir)
Kafka Topic (salary-data)
    ↓ (Veriler geçici olarak saklanır)
Spark Streaming
    ↓ (30 saniyede bir batch işleme)
    - İş rolü bazında analiz
    - Deneyim seviyesi bazında analiz
    - Lokasyon bazında analiz
    - Ortalama, Max, Min, Toplam maaş hesaplamaları
MySQL Veritabanı
    ↓ (Analiz sonuçları saklanır)
Flask Web Uygulaması
    ↓ (Veritabanından veriler okunur)
Web Arayüzü (Tarayıcı)
    ↓ (Kullanıcıya görselleştirilir)
```

### Detaylı Açıklama

#### 1. Kafka Producer (`kafka_producer.py`)
- CSV dosyasındaki maaş verilerini okur
- Her satırı JSON formatına dönüştürür
- Verileri Kafka topic'ine gönderir
- Veri gönderimi tamamlandığında otomatik olarak kapanır

#### 2. Kafka
- Verileri geçici olarak saklar (mesaj kuyruğu)
- Spark Streaming'in verileri okumasını sağlar
- 3 partition ile yüksek performans sağlar

#### 3. Spark Streaming (`spark_streaming.py`)
- Kafka'dan verileri sürekli okur
- **30 saniyede bir batch işleme yapar**
  - Her batch'te Kafka'da biriken tüm yeni verileri işler
  - **Kapasite**: Saniyede binlerce kayıt işleyebilir (sistem kaynaklarına bağlı)
  - **Örnek**: 30 saniyede 1000-10000+ kayıt işlenebilir (veri hacmi ve sistem performansına göre değişir)
- Her batch'te şu analizleri yapar:
  - **İş Rolü Bazında**: Her iş rolü için (AI Engineer, Data Scientist, vb.) istatistikler
  - **Deneyim Seviyesi Bazında**: Entry, Mid, Senior, Executive seviyelerinde maaş dağılımı
  - **Lokasyon Bazında**: Ülke/bölge bazında maaş karşılaştırmaları
- Hesaplanan istatistikler:
  - Kayıt sayısı
  - Ortalama maaş
  - Maksimum maaş
  - Minimum maaş
  - Toplam maaş
- Sonuçları MySQL veritabanına yazar

#### 4. MySQL Veritabanı
- Analiz sonuçları `salary_statistics` tablosunda saklanır
- Her kategori (iş rolü, deneyim, lokasyon) için güncel istatistikler tutulur
- Veriler sürekli güncellenir (ON DUPLICATE KEY UPDATE)

**Veritabanına Yazılan Bilgiler:**

Her batch işlemede, her kategori için şu bilgiler veritabanına yazılır:
- `category`: Kategori adı (örn: "AI Engineer", "Senior", "US")
- `category_type`: Kategori tipi ("job_role", "experience_level", "location")
- `record_count`: Bu kategorideki toplam kayıt sayısı
- `avg_salary`: Ortalama maaş (USD)
- `max_salary`: Maksimum maaş (USD)
- `min_salary`: Minimum maaş (USD)
- `total_salary`: Toplam maaş (USD)
- `analysis_timestamp`: Analiz zamanı

**Veritabanı Yapısı:**

```sql
CREATE TABLE salary_statistics (
    id INT AUTO_INCREMENT PRIMARY KEY,
    category VARCHAR(255) NOT NULL,              -- Kategori adı
    category_type VARCHAR(50) NOT NULL,        -- 'job_role', 'experience_level', 'location'
    record_count INT NOT NULL,                   -- Kayıt sayısı
    avg_salary DECIMAL(15, 2) NOT NULL,         -- Ortalama maaş
    max_salary DECIMAL(15, 2) NOT NULL,         -- Maksimum maaş
    min_salary DECIMAL(15, 2) NOT NULL,         -- Minimum maaş
    total_salary DECIMAL(15, 2) NOT NULL,       -- Toplam maaş
    analysis_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY unique_category (category, category_type),
    KEY idx_category_type (category_type),
    KEY idx_analysis_timestamp (analysis_timestamp)
);
```

#### 5. Flask Web Uygulaması (`flask_app.py`)
- Veritabanından analiz sonuçlarını okur
- RESTful API sağlar:
  - `/api/statistics/job_role` - İş rolü istatistikleri
  - `/api/statistics/experience_level` - Deneyim seviyesi istatistikleri
  - `/api/statistics/location` - Lokasyon istatistikleri
  - `/api/statistics/all` - Tüm istatistikler
- Web arayüzünde verileri görselleştirir
- 30 saniyede bir otomatik yenilenir

#### 6. Web Arayüzü
- Modern ve kullanıcı dostu tasarım
- 3 farklı görünüm:
  - **İş Rolleri**: Her iş rolü için detaylı kartlar
  - **Deneyim Seviyeleri**: Seviye bazında maaş dağılımı
  - **Lokasyonlar**: Bölge bazında karşılaştırmalar
  - **Tüm Veriler**: Tablo formatında tüm veriler
- Gerçek zamanlı güncelleme
- Responsive tasarım

## Özellikler

✅ **Gerçek Zamanlı İşleme**: Veriler sürekli işlenir ve güncellenir  
✅ **Ölçeklenebilir Mimari**: Kafka ve Spark ile büyük veri hacimlerini işleyebilir  
✅ **Otomatik Analiz**: İş rolü, deneyim ve lokasyon bazında otomatik istatistik hesaplama  
✅ **Modern Web Arayüzü**: Kullanıcı dostu ve görsel olarak çekici tasarım  
✅ **Hata Toleransı**: Checkpoint mekanizması ile veri kaybı önlenir  

## Dataset Hakkında

**Dataset**: [Salary Dataset 2024](https://www.kaggle.com/datasets/zahranusrat/salary)

- **Kaynak**: Kaggle
- **Toplam Kayıt Sayısı**: ~16,534 veri satırı
- **Format**: CSV (Comma Separated Values)
- **İçerik**: 2024 yılına ait maaş verileri

**Dataset Kolonları:**
- `work_year`: Çalışma yılı (örn: 2024)
- `experience_level`: Deneyim seviyesi (SE=Senior, MI=Mid, EN=Entry, EX=Executive)
- `employment_type`: İstihdam tipi (FT=Full Time, PT=Part Time, CT=Contract, FL=Freelance)
- `job_title`: İş unvanı (örn: AI Engineer, Data Scientist, Data Engineer)
- `salary`: Maaş (yerel para birimi)
- `salary_currency`: Para birimi (USD, EUR, GBP, vb.)
- `salary_in_usd`: USD cinsinden maaş (normalize edilmiş)
- `employee_residence`: Çalışanın ikamet yeri (ülke kodu)
- `remote_ratio`: Uzaktan çalışma oranı (0=Ofis, 50=Hibrit, 100=Uzaktan)
- `company_location`: Şirket lokasyonu (ülke kodu)
- `company_size`: Şirket büyüklüğü (S=Small, M=Medium, L=Large)

**Veri İşleme:**
- Kafka Producer CSV dosyasını okur ve her satırı JSON formatına dönüştürür
- Deneyim seviyesi kısaltmaları normalize edilir (SE→Senior, MI→Mid, EN→Entry, EX→Executive)
- Geçersiz kayıtlar (boş job_title veya salary <= 0) atlanır
- Veriler Kafka'ya gönderilir ve Spark Streaming tarafından işlenir

## Proje Yapısı

```
BigDataProject/
├── README.md                 # Bu dosya
├── RUN.md                     # Kurulum ve çalıştırma talimatları
├── config.py                  # Konfigürasyon dosyası
├── kafka_producer.py          # Kafka veri gönderici
├── spark_streaming.py         # Spark Streaming analiz motoru
├── flask_app.py              # Flask web uygulaması
├── create_database.sql       # Veritabanı şema dosyası
├── requirements.txt          # Python bağımlılıkları
└── data/
    └── Dataset salary 2024.csv  # Maaş veri seti (~16,534 kayıt)
```

## Kullanım Senaryoları

1. **HR Analizi**: Şirketlerin maaş politikalarını analiz etmek
2. **İş Arama**: İş arayanların maaş beklentilerini belirlemek
3. **Pazar Araştırması**: Sektördeki maaş trendlerini takip etmek
4. **Kariyer Planlama**: Deneyim seviyesine göre maaş beklentilerini görmek

## Teknik Detaylar

- **Batch İşleme Süresi**: 30 saniye
- **Kafka Partitions**: 3
- **Veritabanı**: MySQL 8.0+
- **Python Versiyonu**: 3.8+
- **Spark Versiyonu**: 3.5.0
- **Kafka Versiyonu**: 3.7.2

## Notlar

- Spark Streaming checkpoint mekanizması kullanır, bu sayede uygulama yeniden başlatıldığında kaldığı yerden devam eder
- Veriler gerçek zamanlı olarak işlenir, ancak web arayüzünde görünmesi 30 saniye gecikebilir (batch işleme nedeniyle)
- Büyük veri setleri için Spark'ın performans ayarlarını optimize etmek gerekebilir
