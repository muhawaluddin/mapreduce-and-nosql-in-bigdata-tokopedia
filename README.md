# 🛍️ Tokopedia Big Data Analytics
## Implementation of MapReduce and NoSQL in Big Data

> **Tugas Besar Big Data** — Implementasi MapReduce (Pure Python) + NoSQL (MongoDB) untuk analisis data e-commerce Tokopedia dari Kaggle.

---

## 📋 Deskripsi Proyek

Proyek ini mengimplementasikan:

1. **MapReduce** (Pure Python dengan multi-threading) untuk:
   - **Job 1**: Menghitung total penjualan per produk
   - **Job 2**: Mengidentifikasi produk terlaris (Top-20)
   - **Job 3**: Menganalisis kontribusi tiap produk terhadap total revenue

2. **NoSQL (MongoDB)** sebagai database untuk:
   - Menyimpan raw data produk Tokopedia
   - Menyimpan hasil output setiap MapReduce job

3. **Django Web Interface** untuk:
   - Dashboard analitik interaktif
   - Eksekusi MapReduce via web/CLI
   - MongoDB Explorer
   - REST API

---

## 🏗️ Struktur Proyek

```
tokopedia-bigdata/
├── config/
│   ├── settings.py          # Django + MongoDB config
│   ├── urls.py              # URL routing
│   └── mongodb.py           # MongoDB connection manager
│
├── analytics/               # App: Dataset & NoSQL
│   ├── views.py             # Load Kaggle, CSV upload, product list
│   ├── urls.py
│   └── management/commands/
│       └── load_tokopedia.py  # CLI: load dataset
│
├── mapreduce/               # App: MapReduce Engine
│   ├── engine.py            # Core MapReduce (MAP→SHUFFLE→REDUCE)
│   ├── jobs.py              # 3 MapReduce Jobs
│   ├── views.py             # Dashboard & hasil
│   ├── urls.py
│   └── management/commands/
│       └── run_mapreduce.py   # CLI: run jobs
│
├── templates/               # HTML Templates (dark mode)
│   ├── base.html
│   ├── analytics/
│   └── mapreduce/
│
└── static/
    ├── css/main.css
    └── js/main.js
```

---

## ⚙️ Instalasi & Setup

### Prasyarat
- Python 3.9+
- MongoDB (running di `localhost:27017`)
- Kaggle API Key (untuk download dataset)

### 1. Clone & Setup Environment
```bash
cd tokopedia-bigdata
python3 -m venv venv
source venv/bin/activate  # Mac/Linux
# atau: venv\Scripts\activate  # Windows

pip install -r requirements.txt
```

### 2. Setup Kaggle API Key
```bash
# Download kaggle.json dari: kaggle.com → Account → API → Create Token
mkdir -p ~/.kaggle
cp /path/to/kaggle.json ~/.kaggle/
chmod 600 ~/.kaggle/kaggle.json
```

### 3. Pastikan MongoDB Berjalan
```bash
mongod --dbpath /data/db
# atau via Homebrew:
brew services start mongodb-community
```

### 4. Jalankan Django
```bash
python manage.py migrate
python manage.py runserver
```

Buka browser: **http://localhost:8000**

---

## 🚀 Cara Penggunaan

### Via Web Interface (Direkomendasikan)

1. Buka http://localhost:8000
2. Klik **📥 Load Kaggle** → Load dataset Tokopedia
3. Klik **⚡ MapReduce Hub** → Run All Jobs
4. Lihat hasil di Job 1, Job 2, Job 3

### Via Command Line

```bash
# Aktifkan virtual environment
source venv/bin/activate

# Step 1: Download dataset dari Kaggle
python manage.py load_tokopedia --kaggle --drop

# Step 2: Jalankan semua MapReduce jobs
python manage.py run_mapreduce --workers 4

# Atau per-job:
python manage.py run_mapreduce --job 1  # Total penjualan
python manage.py run_mapreduce --job 2 --top-n 20  # Produk terlaris
python manage.py run_mapreduce --job 3  # Revenue kontribusi

# Jika punya file CSV lokal:
python manage.py load_tokopedia --path /path/to/tokopedia.csv
```

---

## 🗺️ MapReduce: Algoritma Detail

### Fase-Fase MapReduce

```
INPUT DATA (MongoDB: products)
         │
         ▼  MAP PHASE (Paralel: 4 workers via ThreadPoolExecutor)
┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐
│ Worker 1 │  │ Worker 2 │  │ Worker 3 │  │ Worker 4 │
│ chunk 1  │  │ chunk 2  │  │ chunk 3  │  │ chunk 4  │
└──────────┘  └──────────┘  └──────────┘  └──────────┘
Emit: (product_name, value) pairs
         │
         ▼  SHUFFLE PHASE (Group by key)
"Baju Batik"  → [150, 200, 75, ...]
"Sepatu Kulit" → [300, 420, ...]
         │
         ▼  REDUCE PHASE
"Baju Batik"   → SUM = 425 terjual
"Sepatu Kulit" → SUM = 720 terjual
         │
         ▼  OUTPUT (MongoDB)
Collections: mr_total_sales / mr_terlaris / mr_revenue
```

### Job 1: Total Penjualan Per Produk
```python
# MAP
def mapper(record):
    key   = record['product_name']
    value = record['sold_count']
    emit(key, value)

# REDUCE
def reducer(key, values):
    emit(key, sum(values))
```

### Job 2: Produk Terlaris
```python
# Sama dengan Job 1, ditambah:
results.sort(key=lambda x: x['total_sold'], reverse=True)
top_results = results[:20]  # Top-20
```

### Job 3: Kontribusi Revenue
```python
# MAP
def mapper(record):
    key     = record['product_name']
    revenue = parse_price(record['price']) * record['sold_count']
    emit(key, revenue)

# REDUCE + Post-processing
def reducer(key, values):
    emit(key, sum(values))

# Hitung persentase kontribusi
total = sum(item['revenue'] for item in results)
for item in results:
    item['contribution_pct'] = (item['revenue'] / total) * 100
```

---

## 🍃 NoSQL MongoDB: Skema Collections

### Collection: `products` (Raw Data)
```json
{
  "product_id": "12345_1717200000",
  "product_name": "Baju Batik Premium",
  "category": "Fashion",
  "price": "Rp 150.000",
  "price_numeric": 150000.0,
  "sold_count": 425,
  "rating": 4.8,
  "shop_name": "Toko Batik Nusantara",
  "location": "Jakarta",
  "source_file": "tokopedia_listings.csv",
  "imported_at": 1717200000.0
}
```

### Collection: `mr_total_sales` (Job 1 Output)
```json
{
  "rank": 1,
  "product_name": "Sepatu Kulit Pria",
  "total_sold": 1250,
  "job_name": "Total Penjualan Per Produk",
  "processed_at": 1717200100.0
}
```

### Collection: `mr_terlaris` (Job 2 Output)
```json
{
  "rank": 1,
  "product_name": "Sepatu Kulit Pria",
  "total_sold": 1250,
  "is_top": true,
  "top_n": 20,
  "job_name": "Identifikasi Produk Terlaris",
  "processed_at": 1717200150.0
}
```

### Collection: `mr_revenue` (Job 3 Output)
```json
{
  "rank": 1,
  "product_name": "Laptop Gaming ASUS",
  "revenue": 187500000.0,
  "contribution_pct": 12.45,
  "cumulative_pct": 12.45,
  "total_revenue": 1500000000.0,
  "job_name": "Kontribusi Revenue Per Produk",
  "processed_at": 1717200200.0
}
```

---

## 🌐 API Endpoints

| Method | URL | Deskripsi |
|--------|-----|-----------|
| GET | `/` | Dashboard utama |
| POST | `/load-kaggle/` | Download dataset dari Kaggle |
| POST | `/upload/` | Upload CSV manual |
| GET | `/products/` | Daftar produk MongoDB |
| GET | `/mongodb-explorer/` | MongoDB explorer |
| GET | `/mapreduce/` | MapReduce hub |
| POST | `/mapreduce/run/` | Jalankan semua jobs |
| POST | `/mapreduce/run/job1/` | Jalankan Job 1 |
| POST | `/mapreduce/run/job2/` | Jalankan Job 2 |
| POST | `/mapreduce/run/job3/` | Jalankan Job 3 |
| GET | `/mapreduce/results/job1/` | Hasil Job 1 |
| GET | `/mapreduce/results/job2/` | Hasil Job 2 |
| GET | `/mapreduce/results/job3/` | Hasil Job 3 |
| GET | `/mapreduce/api/stats/` | Statistik ringkasan (JSON) |
| GET | `/api/summary/` | Ringkasan dataset (JSON) |

---

## 👥 Kontribusi Tim (Contoh Pembagian)

| No | Nama | Tugas |
|----|------|-------|
| 1 | Anggota 1 | Setup MongoDB + data ingestion pipeline |
| 2 | Anggota 2 | Implementasi MapReduce Engine (engine.py) |
| 3 | Anggota 3 | MapReduce Jobs 1, 2, 3 (jobs.py) |
| 4 | Anggota 4 | Django Web Interface + templates |
| 5 | Anggota 5 | Analisis hasil + dokumentasi + presentasi |

---

## 📊 Dataset

- **Sumber**: Kaggle — [Indonesia E-Commerce Dataset (Tokopedia Listings)](https://www.kaggle.com/datasets/pandaa12/indonesia-e-commerce-dataset-tokopedia-listings)
- **Format**: CSV
- **Ukuran**: 10,000+ records produk Tokopedia

---

## 🛠️ Tech Stack

| Teknologi | Peran |
|-----------|-------|
| **Python 3** | Backend & MapReduce Engine |
| **Django 4.2** | Web Framework |
| **MongoDB** | NoSQL Database |
| **pymongo** | MongoDB Python Driver |
| **pandas** | Data cleaning & preprocessing |
| **kagglehub** | Download dataset dari Kaggle |
| **ThreadPoolExecutor** | Simulasi paralel pada MAP phase |
