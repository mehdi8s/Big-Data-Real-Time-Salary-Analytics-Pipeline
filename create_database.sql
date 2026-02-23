CREATE DATABASE IF NOT EXISTS salary_analysis;
USE salary_analysis;

-- Spark Streaming'in ürettiği analiz sonuçlarını saklayan tablo
CREATE TABLE IF NOT EXISTS salary_statistics (
    id INT AUTO_INCREMENT PRIMARY KEY,
    category VARCHAR(255) NOT NULL,
    category_type VARCHAR(50) NOT NULL,  -- 'job_role', 'experience_level', 'location'
    record_count INT NOT NULL,
    avg_salary DECIMAL(15, 2) NOT NULL,
    max_salary DECIMAL(15, 2) NOT NULL,
    min_salary DECIMAL(15, 2) NOT NULL,
    total_salary DECIMAL(15, 2) NOT NULL,
    analysis_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY unique_category (category, category_type),
    KEY idx_category_type (category_type),
    KEY idx_analysis_timestamp (analysis_timestamp)
);

