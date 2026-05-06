"""
MapReduce Jobs — Tiga Job Utama sesuai Tujuan Tugas

1. Job Total Penjualan Per Produk
2. Job Produk Terlaris
3. Job Kontribusi Revenue Per Produk
"""

import logging
import time
from typing import List, Dict, Any
from .engine import (
    MapReduceEngine,
    mapper_total_penjualan,
    mapper_revenue,
    mapper_penjualan_per_kategori,
    reducer_sum,
    calculate_revenue_contribution,
)
from config.mongodb import get_collection

logger = logging.getLogger(__name__)


class JobTotalPenjualan:
    """
    JOB 1: Menghitung total penjualan (sold_count) per produk.
    
    MAP   : (product_name) → sold_count
    REDUCE: SUM sold_count per product_name
    Simpan: Collection mr_total_sales di MongoDB
    """

    JOB_NAME = "Total Penjualan Per Produk"

    @classmethod
    def run(cls, data: List[Dict], num_workers: int = 4) -> Dict:
        engine = MapReduceEngine(num_workers=num_workers)
        results = engine.run(
            data=data,
            mapper_fn=mapper_total_penjualan,
            reducer_fn=reducer_sum,
            job_name=cls.JOB_NAME,
        )

        # Simpan ke MongoDB
        col = get_collection('mapreduce_sales')
        col.drop()
        if results:
            documents = [
                {
                    'rank': r['rank'],
                    'product_name': r['key'],
                    'total_sold': r['value'],
                    'job_name': cls.JOB_NAME,
                    'processed_at': time.time(),
                }
                for r in results
            ]
            col.insert_many(documents)

        stats = engine.stats.get(cls.JOB_NAME, {})
        logger.info("✅ Job1 selesai: %d produk tersimpan di MongoDB", len(results))

        return {
            'job': cls.JOB_NAME,
            'total_products': len(results),
            'results': results[:100],  # top 100 untuk response
            'stats': stats,
        }


class JobProdukTerlaris:
    """
    JOB 2: Mengidentifikasi produk terlaris.
    
    Sama dengan Job1 tapi fokus pada ranking dan top-N.
    MAP   : (product_name) → sold_count
    REDUCE: SUM → sort desc → Top-N
    Simpan: Collection mr_terlaris di MongoDB
    """

    JOB_NAME = "Identifikasi Produk Terlaris"

    @classmethod
    def run(cls, data: List[Dict], top_n: int = 20, num_workers: int = 4) -> Dict:
        engine = MapReduceEngine(num_workers=num_workers)
        results = engine.run(
            data=data,
            mapper_fn=mapper_total_penjualan,
            reducer_fn=reducer_sum,
            job_name=cls.JOB_NAME,
        )

        top_results = results[:top_n]

        # Simpan ke MongoDB
        col = get_collection('mapreduce_terlaris')
        col.drop()
        if top_results:
            documents = [
                {
                    'rank': r['rank'],
                    'product_name': r['key'],
                    'total_sold': r['value'],
                    'is_top': True,
                    'top_n': top_n,
                    'job_name': cls.JOB_NAME,
                    'processed_at': time.time(),
                }
                for r in top_results
            ]
            col.insert_many(documents)

        stats = engine.stats.get(cls.JOB_NAME, {})
        logger.info("✅ Job2 selesai: Top-%d produk terlaris tersimpan", top_n)

        return {
            'job': cls.JOB_NAME,
            'top_n': top_n,
            'results': top_results,
            'stats': stats,
        }


class JobRevenueKontribusi:
    """
    JOB 3: Menganalisis kontribusi tiap produk terhadap total revenue.
    
    MAP   : (product_name) → price * sold_count (revenue)
    REDUCE: SUM revenue per product → hitung % kontribusi
    Simpan: Collection mr_revenue di MongoDB
    """

    JOB_NAME = "Kontribusi Revenue Per Produk"

    @classmethod
    def run(cls, data: List[Dict], num_workers: int = 4) -> Dict:
        engine = MapReduceEngine(num_workers=num_workers)
        results = engine.run(
            data=data,
            mapper_fn=mapper_revenue,
            reducer_fn=reducer_sum,
            job_name=cls.JOB_NAME,
        )

        # Hitung persentase kontribusi
        results_with_pct = calculate_revenue_contribution(results)
        total_revenue = results_with_pct[0].get('total_revenue', 0) if results_with_pct else 0

        # Simpan ke MongoDB
        col = get_collection('mapreduce_revenue')
        col.drop()
        if results_with_pct:
            documents = [
                {
                    'rank': r['rank'],
                    'product_name': r['key'],
                    'revenue': round(r['value'], 2),
                    'contribution_pct': r.get('contribution_pct', 0),
                    'cumulative_pct': r.get('cumulative_pct', 0),
                    'total_revenue': total_revenue,
                    'job_name': cls.JOB_NAME,
                    'processed_at': time.time(),
                }
                for r in results_with_pct
            ]
            col.insert_many(documents)

        stats = engine.stats.get(cls.JOB_NAME, {})
        logger.info("✅ Job3 selesai: %d produk revenue tersimpan, total=%.2f", len(results), total_revenue)

        return {
            'job': cls.JOB_NAME,
            'total_products': len(results_with_pct),
            'total_revenue': total_revenue,
            'results': results_with_pct[:100],
            'stats': stats,
        }


def run_all_jobs(data: List[Dict], num_workers: int = 4) -> Dict:
    """
    Jalankan semua 3 MapReduce job sekaligus.
    Returns: summary semua job
    """
    logger.info("=" * 60)
    logger.info("🚀 Mulai semua MapReduce Jobs: %d records", len(data))
    logger.info("=" * 60)

    overall_start = time.time()

    job1 = JobTotalPenjualan.run(data, num_workers)
    job2 = JobProdukTerlaris.run(data, top_n=20, num_workers=num_workers)
    job3 = JobRevenueKontribusi.run(data, num_workers)

    overall_time = time.time() - overall_start

    logger.info("=" * 60)
    logger.info("✅ Semua jobs selesai dalam %.2fs", overall_time)
    logger.info("=" * 60)

    return {
        'total_records_processed': len(data),
        'total_time_sec': round(overall_time, 4),
        'jobs': {
            'job1_total_penjualan': job1,
            'job2_produk_terlaris': job2,
            'job3_revenue_kontribusi': job3,
        }
    }
