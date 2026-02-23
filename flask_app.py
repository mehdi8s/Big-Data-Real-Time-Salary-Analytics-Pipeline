#!/usr/bin/env python3
"""
Flask Web Arayüzü - Veritabanındaki analiz sonuçlarını görüntüler
Gerçek zamanlı maaş istatistiklerini gösterir
"""

from flask import Flask, render_template_string, jsonify
import pymysql
import config
from datetime import datetime

app = Flask(__name__)


def get_db_connection():
    """Veritabanı bağlantısı oluşturur"""
    try:
        connection = pymysql.connect(
            host=config.DB_CONFIG["host"],
            port=config.DB_CONFIG["port"],
            user=config.DB_CONFIG["user"],
            password=config.DB_CONFIG["password"],
            database=config.DB_CONFIG["database"],
            charset='utf8mb4',
            cursorclass=pymysql.cursors.DictCursor
        )
        return connection
    except Exception as e:
        print(f"✗ Veritabanı bağlantı hatası: {e}")
        return None


def get_statistics_by_category_type(category_type):
    """Belirli bir kategori tipine göre istatistikleri getirir"""
    connection = get_db_connection()
    if not connection:
        return []
    
    try:
        with connection.cursor() as cursor:
            query = """
                SELECT category, record_count, avg_salary, max_salary, min_salary, 
                       total_salary, analysis_timestamp
                FROM salary_statistics
                WHERE category_type = %s
                ORDER BY avg_salary DESC
            """
            cursor.execute(query, (category_type,))
            results = cursor.fetchall()
            
            # Decimal tipini float'a çevir
            for result in results:
                result['avg_salary'] = float(result['avg_salary'])
                result['max_salary'] = float(result['max_salary'])
                result['min_salary'] = float(result['min_salary'])
                result['total_salary'] = float(result['total_salary'])
            
            return results
    except Exception as e:
        print(f"✗ Veri çekme hatası: {e}")
        return []
    finally:
        connection.close()


def get_all_statistics():
    """Tüm istatistikleri getirir"""
    connection = get_db_connection()
    if not connection:
        return []
    
    try:
        with connection.cursor() as cursor:
            query = """
                SELECT category, category_type, record_count, avg_salary, max_salary, 
                       min_salary, total_salary, analysis_timestamp
                FROM salary_statistics
                ORDER BY analysis_timestamp DESC, category_type, avg_salary DESC
                LIMIT 100
            """
            cursor.execute(query)
            results = cursor.fetchall()
            
            # Decimal tipini float'a çevir
            for result in results:
                result['avg_salary'] = float(result['avg_salary'])
                result['max_salary'] = float(result['max_salary'])
                result['min_salary'] = float(result['min_salary'])
                result['total_salary'] = float(result['total_salary'])
            
            return results
    except Exception as e:
        print(f"✗ Veri çekme hatası: {e}")
        return []
    finally:
        connection.close()


# HTML Template
HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="tr">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Gerçek Zamanlı Maaş Analizi</title>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }
        
        body {
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        
        .header {
            background: white;
            padding: 30px;
            border-radius: 10px;
            box-shadow: 0 10px 30px rgba(0,0,0,0.2);
            margin-bottom: 30px;
            text-align: center;
        }
        
        .header h1 {
            color: #333;
            margin-bottom: 10px;
            font-size: 2.5em;
        }
        
        .header p {
            color: #666;
            font-size: 1.1em;
        }
        
        .tabs {
            display: flex;
            gap: 10px;
            margin-bottom: 20px;
            background: white;
            padding: 10px;
            border-radius: 10px;
            box-shadow: 0 5px 15px rgba(0,0,0,0.1);
        }
        
        .tab {
            padding: 12px 24px;
            background: #f0f0f0;
            border: none;
            border-radius: 5px;
            cursor: pointer;
            font-size: 16px;
            font-weight: bold;
            transition: all 0.3s;
        }
        
        .tab:hover {
            background: #e0e0e0;
        }
        
        .tab.active {
            background: #667eea;
            color: white;
        }
        
        .content {
            background: white;
            padding: 30px;
            border-radius: 10px;
            box-shadow: 0 10px 30px rgba(0,0,0,0.2);
            min-height: 500px;
        }
        
        .stats-grid {
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(300px, 1fr));
            gap: 20px;
            margin-top: 20px;
        }
        
        .stat-card {
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            padding: 25px;
            border-radius: 10px;
            box-shadow: 0 5px 15px rgba(0,0,0,0.2);
            transition: transform 0.3s;
        }
        
        .stat-card:hover {
            transform: translateY(-5px);
        }
        
        .stat-card h3 {
            font-size: 1.3em;
            margin-bottom: 15px;
            border-bottom: 2px solid rgba(255,255,255,0.3);
            padding-bottom: 10px;
        }
        
        .stat-item {
            margin: 10px 0;
            display: flex;
            justify-content: space-between;
        }
        
        .stat-label {
            font-weight: 500;
        }
        
        .stat-value {
            font-weight: bold;
            font-size: 1.1em;
        }
        
        .table-container {
            overflow-x: auto;
            margin-top: 20px;
        }
        
        table {
            width: 100%;
            border-collapse: collapse;
            margin-top: 20px;
        }
        
        th, td {
            padding: 15px;
            text-align: left;
            border-bottom: 1px solid #ddd;
        }
        
        th {
            background: #667eea;
            color: white;
            font-weight: bold;
        }
        
        tr:hover {
            background: #f5f5f5;
        }
        
        .refresh-btn {
            background: #667eea;
            color: white;
            padding: 12px 24px;
            border: none;
            border-radius: 5px;
            cursor: pointer;
            font-size: 16px;
            font-weight: bold;
            margin-bottom: 20px;
            transition: background 0.3s;
        }
        
        .refresh-btn:hover {
            background: #5568d3;
        }
        
        .no-data {
            text-align: center;
            padding: 50px;
            color: #999;
            font-size: 1.2em;
        }
        
        .timestamp {
            color: #999;
            font-size: 0.9em;
            margin-top: 10px;
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>📊 Gerçek Zamanlı Maaş Analizi Pipeline</h1>
            <p>Kafka + Spark Streaming + SQL + Flask</p>
        </div>
        
        <div class="tabs">
            <button class="tab active" onclick="showTab('job_role')">İş Rolleri</button>
            <button class="tab" onclick="showTab('experience_level')">Deneyim Seviyeleri</button>
            <button class="tab" onclick="showTab('location')">Lokasyonlar</button>
            <button class="tab" onclick="showTab('all')">Tüm Veriler</button>
        </div>
        
        <div class="content">
            <button class="refresh-btn" onclick="loadData()">🔄 Yenile</button>
            <div id="content-area">
                <div class="no-data">Veri yükleniyor...</div>
            </div>
        </div>
    </div>
    
    <script>
        let currentTab = 'job_role';
        
        function showTab(tab) {
            currentTab = tab;
            document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
            event.target.classList.add('active');
            loadData();
        }
        
        function formatCurrency(value) {
            return new Intl.NumberFormat('tr-TR', {
                style: 'currency',
                currency: 'USD',
                minimumFractionDigits: 0,
                maximumFractionDigits: 0
            }).format(value);
        }
        
        function formatDate(dateString) {
            const date = new Date(dateString);
            return date.toLocaleString('tr-TR');
        }
        
        function renderStats(data) {
            const contentArea = document.getElementById('content-area');
            
            if (!data || data.length === 0) {
                contentArea.innerHTML = '<div class="no-data">Henüz veri bulunmuyor. Spark Streaming çalışıyor mu kontrol edin.</div>';
                return;
            }
            
            if (currentTab === 'all') {
                let html = '<table><thead><tr><th>Kategori</th><th>Tip</th><th>Kayıt Sayısı</th><th>Ortalama Maaş</th><th>Max Maaş</th><th>Min Maaş</th><th>Toplam Maaş</th><th>Analiz Zamanı</th></tr></thead><tbody>';
                data.forEach(item => {
                    html += `<tr>
                        <td><strong>${item.category}</strong></td>
                        <td>${item.category_type}</td>
                        <td>${item.record_count}</td>
                        <td>${formatCurrency(item.avg_salary)}</td>
                        <td>${formatCurrency(item.max_salary)}</td>
                        <td>${formatCurrency(item.min_salary)}</td>
                        <td>${formatCurrency(item.total_salary)}</td>
                        <td>${formatDate(item.analysis_timestamp)}</td>
                    </tr>`;
                });
                html += '</tbody></table>';
                contentArea.innerHTML = html;
            } else {
                let html = '<div class="stats-grid">';
                data.forEach(item => {
                    html += `
                        <div class="stat-card">
                            <h3>${item.category}</h3>
                            <div class="stat-item">
                                <span class="stat-label">Kayıt Sayısı:</span>
                                <span class="stat-value">${item.record_count}</span>
                            </div>
                            <div class="stat-item">
                                <span class="stat-label">Ortalama Maaş:</span>
                                <span class="stat-value">${formatCurrency(item.avg_salary)}</span>
                            </div>
                            <div class="stat-item">
                                <span class="stat-label">Max Maaş:</span>
                                <span class="stat-value">${formatCurrency(item.max_salary)}</span>
                            </div>
                            <div class="stat-item">
                                <span class="stat-label">Min Maaş:</span>
                                <span class="stat-value">${formatCurrency(item.min_salary)}</span>
                            </div>
                            <div class="stat-item">
                                <span class="stat-label">Toplam Maaş:</span>
                                <span class="stat-value">${formatCurrency(item.total_salary)}</span>
                            </div>
                            <div class="timestamp">Son Güncelleme: ${formatDate(item.analysis_timestamp)}</div>
                        </div>
                    `;
                });
                html += '</div>';
                contentArea.innerHTML = html;
            }
        }
        
        function loadData() {
            const endpoint = currentTab === 'all' 
                ? '/api/statistics/all'
                : `/api/statistics/${currentTab}`;
            
            fetch(endpoint)
                .then(response => response.json())
                .then(data => {
                    renderStats(data);
                })
                .catch(error => {
                    console.error('Hata:', error);
                    document.getElementById('content-area').innerHTML = 
                        '<div class="no-data">Veri yüklenirken hata oluştu. Lütfen tekrar deneyin.</div>';
                });
        }
        
        // İlk yükleme
        loadData();
        
        // Her 30 saniyede bir otomatik yenile (Spark Streaming ile senkronize)
        setInterval(loadData, 30000);
    </script>
</body>
</html>
"""


@app.route('/')
def index():
    """Ana sayfa"""
    return render_template_string(HTML_TEMPLATE)


@app.route('/api/statistics/job_role')
def get_job_role_statistics():
    """İş rolü bazında istatistikleri API olarak döner"""
    stats = get_statistics_by_category_type('job_role')
    return jsonify(stats)


@app.route('/api/statistics/experience_level')
def get_experience_level_statistics():
    """Deneyim seviyesi bazında istatistikleri API olarak döner"""
    stats = get_statistics_by_category_type('experience_level')
    return jsonify(stats)


@app.route('/api/statistics/location')
def get_location_statistics():
    """Lokasyon bazında istatistikleri API olarak döner"""
    stats = get_statistics_by_category_type('location')
    return jsonify(stats)


@app.route('/api/statistics/all')
def get_all_statistics_api():
    """Tüm istatistikleri API olarak döner"""
    stats = get_all_statistics()
    return jsonify(stats)


if __name__ == '__main__':
    print("=" * 60)
    print("Flask Web Arayüzü Başlatılıyor...")
    print("=" * 60)
    print(f"🌐 Web arayüzü: http://localhost:{config.FLASK_PORT}")
    print(f"📊 API: http://localhost:{config.FLASK_PORT}/api/statistics/job_role")
    print("\nDurdurmak için Ctrl+C basın\n")
    
    app.run(
        host=config.FLASK_HOST,
        port=config.FLASK_PORT,
        debug=config.FLASK_DEBUG
    )

