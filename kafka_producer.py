#!/usr/bin/env python3
"""
Kafka Producer - CSV verilerini Kafka topic'ine gönderir
CSV dosyasını okur ve her satırı JSON formatında Kafka'ya gönderir
"""

import json
import time
import csv
from kafka import KafkaProducer
from kafka.errors import KafkaError
import config


def create_kafka_producer():
    """Kafka Producer oluşturur"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[config.KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3
        )
        print(f"✓ Kafka Producer başarıyla oluşturuldu: {config.KAFKA_BOOTSTRAP_SERVERS}")
        return producer
    except KafkaError as e:
        print(f"✗ Kafka Producer oluşturulurken hata: {e}")
        raise


def normalize_experience_level(exp_value):
    """Experience level kısaltmalarını normalize eder (SE/MI/EN/EX -> Senior/Mid/Entry/Executive)"""
    exp_str = str(exp_value).strip().upper()
    mapping = {
        'EN': 'Entry',
        'MI': 'Mid', 
        'SE': 'Senior',
        'EX': 'Executive',
        'ENTRY': 'Entry',
        'MID': 'Mid',
        'SENIOR': 'Senior',
        'EXECUTIVE': 'Executive'
    }
    return mapping.get(exp_str, 'Mid')


def read_csv_and_send_to_kafka(csv_file_path, producer, topic):
    """CSV dosyasını okuyup Kafka'ya gönderir (Kaggle formatını destekler)"""
    try:
        with open(csv_file_path, 'r', encoding='utf-8') as file:
            csv_reader = csv.DictReader(file)
            
            record_count = 0
            skipped_count = 0
            for row in csv_reader:
                # Kaggle formatındaki kolonları proje formatına eşle
                # Kaggle: job_title, experience_level (SE/MI/EN/EX), company_location, salary_in_usd, salary_currency
                
                # Job role - job_title varsa onu kullan, yoksa job_role'ü kontrol et
                job_role = row.get('job_title') or row.get('job_role', '')
                
                # Experience level - normalize et
                exp_level = row.get('experience_level', '')
                experience_level = normalize_experience_level(exp_level)
                
                # Location - company_location varsa onu kullan, yoksa location'ı kontrol et
                location = row.get('company_location') or row.get('location', '')
                
                # Salary - salary_in_usd varsa onu kullan (USD'ye çevrilmiş), yoksa salary'yi kontrol et
                salary_str = row.get('salary_in_usd') or row.get('salary', '0')
                try:
                    salary = float(str(salary_str).replace(',', '').replace('$', '').strip())
                except (ValueError, AttributeError):
                    salary = 0.0
                
                # Currency - salary_currency varsa onu kullan, yoksa currency'yi kontrol et
                currency = row.get('salary_currency') or row.get('currency', 'USD')
                
                # Timestamp - timestamp varsa onu kullan, yoksa şu anki zamanı kullan
                timestamp = row.get('timestamp') or str(int(time.time()))
                
                # Veriyi hazırla
                data = {
                    'job_role': job_role,
                    'experience_level': experience_level,
                    'location': location,
                    'salary': salary,
                    'currency': currency.upper(),
                    'timestamp': timestamp
                }
                
                # Geçersiz kayıtları atla
                if not job_role or salary <= 0:
                    skipped_count += 1
                    if skipped_count <= 5:  # İlk 5 atlanan kaydı göster
                        print(f"⚠ Atlandı - Job Role: '{job_role}', Salary: {salary}")
                    continue
                
                # Kafka'ya gönder (job_role key olarak kullanılır)
                key = data['job_role'].replace(' ', '_').lower()
                
                future = producer.send(
                    topic,
                    key=key,
                    value=data
                )
                
                # Gönderimin başarılı olup olmadığını kontrol et
                try:
                    record_metadata = future.get(timeout=10)
                    record_count += 1
                    print(f"[{record_count}] Gönderildi - Topic: {record_metadata.topic}, "
                          f"Partition: {record_metadata.partition}, "
                          f"Offset: {record_metadata.offset}, "
                          f"Job Role: {data['job_role']}")
                except KafkaError as e:
                    print(f"✗ Mesaj gönderilirken hata: {e}")
                
                # Gerçek zamanlı veri akışı simülasyonu için kısa bekleme
                time.sleep(0.1)  # 100ms bekleme
            
            print(f"\n✓ Toplam {record_count} kayıt Kafka'ya gönderildi")
            if skipped_count > 0:
                print(f"⚠ {skipped_count} kayıt atlandı (geçersiz job_role veya salary)")
            
    except FileNotFoundError:
        print(f"✗ CSV dosyası bulunamadı: {csv_file_path}")
        print("Lütfen CSV dosyasının yolunu kontrol edin.")
    except Exception as e:
        print(f"✗ Hata oluştu: {e}")
        raise


def main():
    """Ana fonksiyon"""
    print("=" * 60)
    print("Kafka Producer - CSV'den Kafka'ya Veri Gönderimi")
    print("=" * 60)
    
    # Kafka Producer oluştur
    producer = create_kafka_producer()
    
    # CSV dosyasını oku ve Kafka'ya gönder
    print(f"\nCSV dosyası okunuyor: {config.CSV_FILE_PATH}")
    read_csv_and_send_to_kafka(config.CSV_FILE_PATH, producer, config.KAFKA_TOPIC)
    
    # Producer'ı kapat
    producer.flush()
    producer.close()
    print("\n✓ Kafka Producer kapatıldı")


if __name__ == "__main__":
    main()

