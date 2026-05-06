"""
MapReduce Views — Endpoint untuk eksekusi dan tampilan hasil MapReduce
"""

import json
import logging
from django.shortcuts import render
from django.http import JsonResponse
from django.views.decorators.http import require_POST, require_GET
from django.views.decorators.csrf import csrf_exempt

from config.mongodb import get_collection
from .jobs import (
    JobTotalPenjualan,
    JobProdukTerlaris,
    JobRevenueKontribusi,
    run_all_jobs,
)

logger = logging.getLogger(__name__)


def _get_all_products():
    """Ambil semua data produk dari MongoDB."""
    col = get_collection('products')
    return list(col.find({}, {'_id': 0}))


def mapreduce_dashboard(request):
    """Dashboard utama MapReduce."""
    # Cek apakah ada data di MongoDB
    products_col = get_collection('products')
    total_products = products_col.count_documents({})

    # Cek hasil job yang sudah ada
    job1_count = get_collection('mapreduce_sales').count_documents({})
    job2_count = get_collection('mapreduce_terlaris').count_documents({})
    job3_count = get_collection('mapreduce_revenue').count_documents({})

    context = {
        'total_products': total_products,
        'job1_done': job1_count > 0,
        'job2_done': job2_count > 0,
        'job3_done': job3_count > 0,
        'job1_count': job1_count,
        'job2_count': job2_count,
        'job3_count': job3_count,
    }
    return render(request, 'mapreduce/dashboard.html', context)


@csrf_exempt
def run_mapreduce(request):
    """Jalankan semua MapReduce jobs."""
    if request.method != 'POST':
        return JsonResponse({'error': 'Method not allowed'}, status=405)

    try:
        data = _get_all_products()
        if not data:
            return JsonResponse({'error': 'Data produk kosong. Upload dataset terlebih dahulu.'}, status=400)

        num_workers = int(request.POST.get('num_workers', 4))
        result = run_all_jobs(data, num_workers=num_workers)

        # Hapus hasil yang tidak serializable
        return JsonResponse({
            'success': True,
            'total_records': result['total_records_processed'],
            'total_time_sec': result['total_time_sec'],
            'job1_products': result['jobs']['job1_total_penjualan']['total_products'],
            'job2_top_n': result['jobs']['job2_produk_terlaris']['top_n'],
            'job3_total_revenue': result['jobs']['job3_revenue_kontribusi']['total_revenue'],
        })

    except Exception as e:
        logger.exception("Error run_mapreduce")
        return JsonResponse({'error': str(e)}, status=500)


@csrf_exempt
def run_job1(request):
    """Jalankan Job 1: Total Penjualan Per Produk."""
    if request.method != 'POST':
        return JsonResponse({'error': 'Method not allowed'}, status=405)
    try:
        data = _get_all_products()
        result = JobTotalPenjualan.run(data)
        return JsonResponse({
            'success': True,
            'job': result['job'],
            'total_products': result['total_products'],
            'stats': result['stats'],
            'top5': result['results'][:5],
        })
    except Exception as e:
        return JsonResponse({'error': str(e)}, status=500)


@csrf_exempt
def run_job2(request):
    """Jalankan Job 2: Produk Terlaris."""
    if request.method != 'POST':
        return JsonResponse({'error': 'Method not allowed'}, status=405)
    try:
        data = _get_all_products()
        top_n = int(request.POST.get('top_n', 20))
        result = JobProdukTerlaris.run(data, top_n=top_n)
        return JsonResponse({
            'success': True,
            'job': result['job'],
            'top_n': result['top_n'],
            'stats': result['stats'],
            'results': result['results'],
        })
    except Exception as e:
        return JsonResponse({'error': str(e)}, status=500)


@csrf_exempt
def run_job3(request):
    """Jalankan Job 3: Kontribusi Revenue."""
    if request.method != 'POST':
        return JsonResponse({'error': 'Method not allowed'}, status=405)
    try:
        data = _get_all_products()
        result = JobRevenueKontribusi.run(data)
        return JsonResponse({
            'success': True,
            'job': result['job'],
            'total_products': result['total_products'],
            'total_revenue': result['total_revenue'],
            'stats': result['stats'],
            'top10': result['results'][:10],
        })
    except Exception as e:
        return JsonResponse({'error': str(e)}, status=500)


def result_job1(request):
    """Tampilkan hasil Job 1."""
    col = get_collection('mapreduce_sales')
    page = int(request.GET.get('page', 1))
    per_page = 20
    skip = (page - 1) * per_page

    total = col.count_documents({})
    results = list(col.find({}, {'_id': 0}).sort('rank', 1).skip(skip).limit(per_page))
    total_pages = (total + per_page - 1) // per_page

    context = {
        'results': results,
        'total': total,
        'page': page,
        'total_pages': total_pages,
        'job_name': 'Total Penjualan Per Produk',
        'job_num': 1,
    }
    return render(request, 'mapreduce/result_job1.html', context)


def result_job2(request):
    """Tampilkan hasil Job 2."""
    col = get_collection('mapreduce_terlaris')
    results = list(col.find({}, {'_id': 0}).sort('rank', 1))
    context = {
        'results': results,
        'total': len(results),
        'job_name': 'Produk Terlaris',
        'job_num': 2,
    }
    return render(request, 'mapreduce/result_job2.html', context)


def result_job3(request):
    """Tampilkan hasil Job 3."""
    col = get_collection('mapreduce_revenue')
    page = int(request.GET.get('page', 1))
    per_page = 20
    skip = (page - 1) * per_page

    total = col.count_documents({})
    results = list(col.find({}, {'_id': 0}).sort('rank', 1).skip(skip).limit(per_page))
    total_pages = (total + per_page - 1) // per_page

    # Total revenue
    first = col.find_one({}, {'total_revenue': 1, '_id': 0})
    total_revenue = first.get('total_revenue', 0) if first else 0

    context = {
        'results': results,
        'total': total,
        'page': page,
        'total_pages': total_pages,
        'total_revenue': total_revenue,
        'job_name': 'Kontribusi Revenue Per Produk',
        'job_num': 3,
    }
    return render(request, 'mapreduce/result_job3.html', context)


def api_stats(request):
    """API endpoint untuk statistik ringkasan."""
    products_col = get_collection('products')
    sales_col = get_collection('mapreduce_sales')
    terlaris_col = get_collection('mapreduce_terlaris')
    revenue_col = get_collection('mapreduce_revenue')

    # Ambil top produk terlaris
    top_terlaris = list(terlaris_col.find({}, {'_id': 0, 'product_name': 1, 'total_sold': 1, 'rank': 1}).sort('rank', 1).limit(10))

    # Ambil top revenue
    top_revenue = list(revenue_col.find({}, {'_id': 0, 'product_name': 1, 'revenue': 1, 'contribution_pct': 1, 'rank': 1}).sort('rank', 1).limit(10))

    # Total revenue
    first_rev = revenue_col.find_one({}, {'total_revenue': 1, '_id': 0})
    total_revenue = first_rev.get('total_revenue', 0) if first_rev else 0

    return JsonResponse({
        'total_products_raw': products_col.count_documents({}),
        'total_unique_products_analyzed': sales_col.count_documents({}),
        'total_revenue': total_revenue,
        'top_10_terlaris': top_terlaris,
        'top_10_revenue': top_revenue,
    })
