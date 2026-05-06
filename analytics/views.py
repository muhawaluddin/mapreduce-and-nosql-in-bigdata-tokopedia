"""
Analytics Views — Homepage, Dataset Loader, MongoDB Explorer
"""

import os
import csv
import json
import logging
import time
from pathlib import Path

import pandas as pd
from django.shortcuts import render, redirect
from django.http import JsonResponse
from django.conf import settings
from django.views.decorators.csrf import csrf_exempt

from config.mongodb import get_collection, get_db

logger = logging.getLogger(__name__)


def home(request):
    """Homepage — Overview dan statistik sistem."""
    try:
        products_col = get_collection('products')
        total_raw = products_col.count_documents({})
        mongodb_connected = True
    except Exception as e:
        total_raw = 0
        mongodb_connected = False
        logger.warning("MongoDB tidak tersambung: %s", e)

    context = {
        'total_raw': total_raw,
        'mongodb_connected': mongodb_connected,
    }
    return render(request, 'analytics/home.html', context)


@csrf_exempt
def upload_dataset(request):
    """Upload dataset CSV secara manual (untuk demo / tanpa Kaggle API)."""
    if request.method == 'POST' and request.FILES.get('csv_file'):
        csv_file = request.FILES['csv_file']

        if not csv_file.name.endswith('.csv'):
            return JsonResponse({'error': 'File harus berformat CSV'}, status=400)

        try:
            df = pd.read_csv(csv_file)
            records = _clean_and_prepare(df)
            count = _insert_to_mongodb(records)
            return JsonResponse({
                'success': True,
                'message': f'{count} records berhasil diimport ke MongoDB.',
                'total': count,
            })
        except Exception as e:
            logger.exception("Error upload CSV")
            return JsonResponse({'error': str(e)}, status=500)

    return render(request, 'analytics/upload.html')


@csrf_exempt
def load_kaggle_dataset(request):
    """
    Download dan load dataset Tokopedia dari Kaggle.
    Menggunakan kagglehub untuk download otomatis.
    """
    if request.method != 'POST':
        return JsonResponse({'error': 'Method not allowed'}, status=405)

    try:
        import kagglehub

        logger.info("📥 Mengunduh dataset dari Kaggle...")
        path = kagglehub.dataset_download(
            "pandaa12/indonesia-e-commerce-dataset-tokopedia-listings"
        )
        logger.info("✅ Dataset diunduh ke: %s", path)

        # Cari semua file CSV dalam folder dataset
        dataset_path = Path(path)
        csv_files = list(dataset_path.glob('**/*.csv'))

        if not csv_files:
            return JsonResponse({'error': f'Tidak ada file CSV ditemukan di {path}'}, status=400)

        total_imported = 0
        files_processed = []

        # Drop collection lama
        get_collection('products').drop()

        for csv_path in csv_files:
            logger.info("  📄 Memproses: %s", csv_path.name)
            df = pd.read_csv(csv_path, encoding='utf-8', on_bad_lines='skip')
            records = _clean_and_prepare(df, source_file=csv_path.name)
            count = _insert_to_mongodb(records)
            total_imported += count
            files_processed.append({'file': csv_path.name, 'records': count})
            logger.info("  ✅ %d records dari %s", count, csv_path.name)

        # Buat indeks MongoDB untuk performa
        _create_indexes()

        return JsonResponse({
            'success': True,
            'dataset_path': str(path),
            'files_processed': files_processed,
            'total_imported': total_imported,
        })

    except Exception as e:
        logger.exception("Error load Kaggle dataset")
        return JsonResponse({'error': str(e)}, status=500)


def product_list(request):
    """Tampilkan daftar produk dari MongoDB."""
    col = get_collection('products')
    page = int(request.GET.get('page', 1))
    per_page = 20
    skip = (page - 1) * per_page

    query = {}
    search = request.GET.get('search', '').strip()
    if search:
        query['$or'] = [
            {'product_name': {'$regex': search, '$options': 'i'}},
            {'category': {'$regex': search, '$options': 'i'}},
        ]

    total = col.count_documents(query)
    products = list(col.find(query, {'_id': 0}).skip(skip).limit(per_page))
    total_pages = max(1, (total + per_page - 1) // per_page)

    context = {
        'products': products,
        'total': total,
        'page': page,
        'total_pages': total_pages,
        'search': search,
        'skip': skip,
    }
    return render(request, 'analytics/product_list.html', context)


def product_detail(request, product_id):
    """Detail satu produk dari MongoDB."""
    col = get_collection('products')
    product = col.find_one({'product_id': product_id}, {'_id': 0})
    if not product:
        return render(request, 'analytics/404.html', status=404)
    return render(request, 'analytics/product_detail.html', {'product': product})


def api_products(request):
    """REST API: daftar produk dengan filter."""
    col = get_collection('products')
    limit = min(int(request.GET.get('limit', 50)), 200)
    skip = int(request.GET.get('skip', 0))

    products = list(col.find({}, {'_id': 0}).skip(skip).limit(limit))
    return JsonResponse({'data': products, 'count': len(products)})


def api_summary(request):
    """REST API: ringkasan statistik dataset."""
    col = get_collection('products')
    pipeline = [
        {
            '$group': {
                '_id': None,
                'total_products': {'$sum': 1},
                'total_sold': {'$sum': '$sold_count'},
                'avg_price': {'$avg': '$price_numeric'},
                'avg_rating': {'$avg': '$rating'},
                'max_sold': {'$max': '$sold_count'},
                'min_price': {'$min': '$price_numeric'},
                'max_price': {'$max': '$price_numeric'},
            }
        }
    ]
    result = list(col.aggregate(pipeline))
    summary = result[0] if result else {}
    summary.pop('_id', None)

    return JsonResponse({'summary': summary})


def mongodb_explorer(request):
    """MongoDB Explorer — tampilkan info collections."""
    db = get_db()
    collections = []
    for col_name in db.list_collection_names():
        col = db[col_name]
        count = col.count_documents({})
        sample = col.find_one({}, {'_id': 0})
        collections.append({
            'name': col_name,
            'count': count,
            'sample_keys': list(sample.keys()) if sample else [],
        })

    return render(request, 'analytics/mongodb_explorer.html', {'collections': collections})


# ============================================================
# HELPER FUNCTIONS
# ============================================================

def _clean_and_prepare(df: pd.DataFrame, source_file: str = '') -> list:
    """Bersihkan dan normalisasi DataFrame menjadi list of dicts."""

    # Normalisasi nama kolom
    df.columns = [c.strip().lower().replace(' ', '_') for c in df.columns]

    # Mapping kolom yang mungkin berbeda nama
    col_map = {
        'nama_produk': 'product_name',
        'name': 'product_name',
        'title': 'product_name',
        'harga': 'price',
        'harga_(idr)': 'price',
        'terjual': 'sold_count',
        'sold': 'sold_count',
        'jumlah_terjual': 'sold_count',
        'kategori': 'category',
        'penilaian': 'rating',
        'review': 'rating',
        'toko': 'shop_name',
        'seller': 'shop_name',
        'store': 'shop_name',
        'lokasi': 'location',
        'city': 'location',
        'kota': 'location',
        'image_url': 'image',
        'product_url': 'url',
        'link': 'url',
    }
    df = df.rename(columns=col_map)

    # Pastikan kolom wajib ada
    required = ['product_name']
    for col in required:
        if col not in df.columns:
            df[col] = 'Unknown'

    if 'sold_count' not in df.columns:
        df['sold_count'] = 0
    if 'price' not in df.columns:
        df['price'] = 0
    if 'category' not in df.columns:
        df['category'] = 'Uncategorized'
    if 'rating' not in df.columns:
        df['rating'] = 0.0

    # Parse harga jadi numerik
    df['price_numeric'] = df['price'].apply(_parse_price_series)

    # Parse sold_count jadi int
    df['sold_count'] = pd.to_numeric(
        df['sold_count'].astype(str).str.replace('[^0-9]', '', regex=True),
        errors='coerce'
    ).fillna(0).astype(int)

    # Parse rating
    df['rating'] = pd.to_numeric(df['rating'], errors='coerce').fillna(0.0)

    # Hapus duplikat berdasarkan product_name (aggregasi bisa dilakukan di MapReduce)
    # df = df.drop_duplicates(subset=['product_name'])

    # Tambah metadata
    df['source_file'] = source_file
    df['imported_at'] = time.time()

    # Tambah product_id sederhana
    df['product_id'] = df.index.astype(str) + '_' + str(int(time.time()))

    records = df.where(pd.notna(df), None).to_dict('records')
    return records


def _parse_price_series(val) -> float:
    """Parse satu nilai harga ke float."""
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    cleaned = str(val).replace('Rp', '').replace('.', '').replace(',', '.').strip()
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def _insert_to_mongodb(records: list) -> int:
    """Masukkan records ke MongoDB. Return jumlah yang berhasil."""
    if not records:
        return 0
    col = get_collection('products')
    # Insert dalam batch 1000
    batch_size = 1000
    total = 0
    for i in range(0, len(records), batch_size):
        batch = records[i:i + batch_size]
        col.insert_many(batch, ordered=False)
        total += len(batch)
    return total


def _create_indexes():
    """Buat indeks MongoDB untuk performa query."""
    col = get_collection('products')
    col.create_index('product_name')
    col.create_index('category')
    col.create_index([('sold_count', -1)])
    col.create_index([('price_numeric', -1)])
    col.create_index([('rating', -1)])
    logger.info("✅ Indeks MongoDB dibuat")
