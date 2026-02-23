#!/usr/bin/env python3
"""
Spark Streaming - Kafka'dan veriyi okuyup analiz eder ve SQL veritabanına yazar
Gerçek zamanlı maaş analizi yapar
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json
import config
import pymysql


def create_spark_session():
    """Spark Session oluşturur"""
    spark = SparkSession.builder \
        .appName(config.SPARK_APP_NAME) \
        .config("spark.sql.streaming.checkpointLocation", config.SPARK_CHECKPOINT_LOCATION) \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    print("✓ Spark Session oluşturuldu")
    return spark


def read_from_kafka(spark, kafka_bootstrap_servers, topic):
    """Kafka'dan veri okur"""
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Kafka mesajlarını parse et
    schema = StructType([
        StructField("job_role", StringType(), True),
        StructField("experience_level", StringType(), True),
        StructField("location", StringType(), True),
        StructField("salary", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("timestamp", StringType(), True)
    ])
    
    # Value kolonunu parse et (JSON)
    # Önce ham string'i al, sonra parse et ve null olanları filtrele
    df_parsed = df.select(
        col("value").cast("string").alias("raw_value"),
        from_json(col("value").cast("string"), schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).filter(col("data").isNotNull()).select("data.*", "kafka_timestamp")
    
    print("✓ Kafka'dan veri okuma başlatıldı")
    return df_parsed


def perform_analysis(df):
    """Veriyi analiz eder - job role, experience level ve location bazında aggregasyon"""
    
    # Job Role bazında istatistikler
    job_role_stats = df.groupBy("job_role").agg(
        count("*").alias("record_count"),
        avg("salary").alias("avg_salary"),
        max("salary").alias("max_salary"),
        min("salary").alias("min_salary"),
        sum("salary").alias("total_salary"),
        current_timestamp().alias("analysis_timestamp")
    ).withColumnRenamed("job_role", "category") \
     .withColumn("category_type", lit("job_role"))
    
    # Experience Level bazında istatistikler
    exp_level_stats = df.groupBy("experience_level").agg(
        count("*").alias("record_count"),
        avg("salary").alias("avg_salary"),
        max("salary").alias("max_salary"),
        min("salary").alias("min_salary"),
        sum("salary").alias("total_salary"),
        current_timestamp().alias("analysis_timestamp")
    ).withColumnRenamed("experience_level", "category") \
     .withColumn("category_type", lit("experience_level"))
    
    # Location bazında istatistikler
    location_stats = df.groupBy("location").agg(
        count("*").alias("record_count"),
        avg("salary").alias("avg_salary"),
        max("salary").alias("max_salary"),
        min("salary").alias("min_salary"),
        sum("salary").alias("total_salary"),
        current_timestamp().alias("analysis_timestamp")
    ).withColumnRenamed("location", "category") \
     .withColumn("category_type", lit("location"))
    
    # Tüm istatistikleri birleştir
    all_stats = job_role_stats.union(exp_level_stats).union(location_stats)
    
    return all_stats


def write_to_database(df, epoch_id):
    """DataFrame'i SQL veritabanına yazar (MySQL/PostgreSQL)"""
    try:
        # Önce kaç satır geldiğini kontrol et
        row_count = df.count()
        print(f"📊 Batch {epoch_id}: {row_count} satır alındı")
        
        if row_count == 0:
            print("⚠ Boş DataFrame, veritabanına yazma atlanıyor")
            return
        
        # DataFrame'i Pandas'a çevir (küçük batch'ler için uygun)
        pandas_df = df.toPandas()
        
        if pandas_df.empty:
            print("⚠ Pandas DataFrame boş, veritabanına yazma atlanıyor")
            return
        
        # Veritabanı bağlantısı
        connection = pymysql.connect(
            host=config.DB_CONFIG["host"],
            port=config.DB_CONFIG["port"],
            user=config.DB_CONFIG["user"],
            password=config.DB_CONFIG["password"],
            database=config.DB_CONFIG["database"],
            charset='utf8mb4'
        )
        
        cursor = connection.cursor()
        
        # Batch insert için verileri hazırla (daha hızlı)
        query = """
            INSERT INTO salary_statistics 
            (category, category_type, record_count, avg_salary, max_salary, min_salary, total_salary, analysis_timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                record_count = VALUES(record_count),
                avg_salary = VALUES(avg_salary),
                max_salary = VALUES(max_salary),
                min_salary = VALUES(min_salary),
                total_salary = VALUES(total_salary),
                analysis_timestamp = VALUES(analysis_timestamp)
        """
        
        # Tüm satırları bir seferde hazırla
        values = [
            (
                row['category'],
                row['category_type'],
                int(row['record_count']),
                float(row['avg_salary']),
                float(row['max_salary']),
                float(row['min_salary']),
                float(row['total_salary']),
                row['analysis_timestamp']
            )
            for _, row in pandas_df.iterrows()
        ]
        
        # Batch insert (executemany daha hızlı)
        cursor.executemany(query, values)
        connection.commit()
        cursor.close()
        connection.close()
        
        print(f"✓ Batch {epoch_id}: {len(pandas_df)} kayıt veritabanına yazıldı")
        
    except Exception as e:
        print(f"✗ Veritabanına yazma hatası (epoch {epoch_id}): {e}")


def main():
    """Ana fonksiyon"""
    print("=" * 60)
    print("Spark Streaming - Gerçek Zamanlı Maaş Analizi")
    print("=" * 60)
    
    # Spark Session oluştur
    spark = create_spark_session()
    
    # Kafka'dan veri oku
    df_kafka = read_from_kafka(
        spark,
        config.KAFKA_BOOTSTRAP_SERVERS,
        config.KAFKA_TOPIC
    )
    
    # Veriyi analiz et
    df_analysis = perform_analysis(df_kafka)
    
    # Streaming sorgusunu başlat - veritabanına yaz
    # Trigger interval'ı 30 saniyeye çıkarıyoruz (performans için)
    query = df_analysis.writeStream \
        .outputMode("update") \
        .foreachBatch(write_to_database) \
        .trigger(processingTime='30 seconds') \
        .option("checkpointLocation", config.SPARK_CHECKPOINT_LOCATION) \
        .start()
    
    print("\n✓ Spark Streaming başlatıldı")
    print("✓ Veriler 30 saniyede bir analiz edilip veritabanına yazılıyor...")
    print("\nDurdurmak için Ctrl+C basın\n")
    
    # Streaming'i bekle
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n\nStreaming durduruluyor...")
        query.stop()
        print("✓ Spark Streaming durduruldu")


if __name__ == "__main__":
    main()

