"""
Management Command: run_mapreduce
Usage: python manage.py run_mapreduce [--workers 4] [--job 1|2|3|all]

Eksekusi MapReduce jobs untuk analisis data Tokopedia.
"""

import time
import logging
from django.core.management.base import BaseCommand

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = 'Jalankan MapReduce jobs untuk analisis data Tokopedia di MongoDB'

    def add_arguments(self, parser):
        parser.add_argument(
            '--workers',
            type=int,
            default=4,
            help='Jumlah worker threads (default: 4)',
        )
        parser.add_argument(
            '--job',
            type=str,
            default='all',
            choices=['all', '1', '2', '3'],
            help='Job yang akan dijalankan: all, 1, 2, atau 3',
        )
        parser.add_argument(
            '--top-n',
            type=int,
            default=20,
            help='Top N produk terlaris untuk Job 2 (default: 20)',
        )

    def handle(self, *args, **options):
        from config.mongodb import get_collection
        from mapreduce.jobs import (
            JobTotalPenjualan,
            JobProdukTerlaris,
            JobRevenueKontribusi,
            run_all_jobs,
        )

        self.stdout.write(self.style.SUCCESS('=' * 60))
        self.stdout.write(self.style.SUCCESS('  🚀 MapReduce Engine — Tokopedia Big Data'))
        self.stdout.write(self.style.SUCCESS('=' * 60))

        # Ambil data dari MongoDB
        col = get_collection('products')
        total_docs = col.count_documents({})

        if total_docs == 0:
            self.stdout.write(self.style.ERROR(
                '❌ Data produk kosong. Jalankan dulu:\n'
                '   python manage.py load_tokopedia --kaggle'
            ))
            return

        self.stdout.write(f'📊 Total records: {total_docs:,}')
        self.stdout.write(f'⚙️  Workers: {options["workers"]}')

        data = list(col.find({}, {'_id': 0}))
        job_choice = options['job']
        workers = options['workers']

        if job_choice == 'all':
            self._run_all(data, workers)
        elif job_choice == '1':
            self._run_job1(data, workers)
        elif job_choice == '2':
            self._run_job2(data, workers, options['top_n'])
        elif job_choice == '3':
            self._run_job3(data, workers)

    def _run_all(self, data, workers):
        from mapreduce.jobs import run_all_jobs
        self.stdout.write('\n📌 Menjalankan SEMUA Jobs...\n')
        result = run_all_jobs(data, num_workers=workers)
        self._print_summary(result)

    def _run_job1(self, data, workers):
        from mapreduce.jobs import JobTotalPenjualan
        self.stdout.write('\n📌 Job 1: Total Penjualan Per Produk\n')
        result = JobTotalPenjualan.run(data, num_workers=workers)
        stats = result['stats']
        self._print_stats(stats)
        self.stdout.write(f'\nTop 5 Produk Terjual:')
        for r in result['results'][:5]:
            self.stdout.write(f"  #{r['rank']} {r['key'][:50]}: {r['value']:,}")

    def _run_job2(self, data, workers, top_n):
        from mapreduce.jobs import JobProdukTerlaris
        self.stdout.write(f'\n📌 Job 2: Top-{top_n} Produk Terlaris\n')
        result = JobProdukTerlaris.run(data, top_n=top_n, num_workers=workers)
        stats = result['stats']
        self._print_stats(stats)
        self.stdout.write(f'\nTop-{top_n} Produk Terlaris:')
        for r in result['results']:
            self.stdout.write(f"  #{r['rank']} {r['key'][:50]}: {r['value']:,} terjual")

    def _run_job3(self, data, workers):
        from mapreduce.jobs import JobRevenueKontribusi
        self.stdout.write('\n📌 Job 3: Kontribusi Revenue Per Produk\n')
        result = JobRevenueKontribusi.run(data, num_workers=workers)
        stats = result['stats']
        self._print_stats(stats)
        total_rev = result['total_revenue']
        self.stdout.write(f'\nTotal Revenue: Rp {total_rev:,.0f}')
        self.stdout.write('\nTop 5 Revenue:')
        for r in result['results'][:5]:
            self.stdout.write(
                f"  #{r['rank']} {r['key'][:40]}: "
                f"Rp {r['value']:,.0f} ({r.get('contribution_pct', 0):.2f}%)"
            )

    def _print_stats(self, stats):
        self.stdout.write(self.style.SUCCESS('  Stats MapReduce:'))
        self.stdout.write(f"  - Records        : {stats.get('total_records', 0):,}")
        self.stdout.write(f"  - Pairs (MAP)    : {stats.get('total_pairs', 0):,}")
        self.stdout.write(f"  - Unique keys    : {stats.get('unique_keys', 0):,}")
        self.stdout.write(f"  - MAP time       : {stats.get('map_time_sec', 0):.4f}s")
        self.stdout.write(f"  - SHUFFLE time   : {stats.get('shuffle_time_sec', 0):.4f}s")
        self.stdout.write(f"  - REDUCE time    : {stats.get('reduce_time_sec', 0):.4f}s")
        self.stdout.write(f"  - TOTAL time     : {stats.get('total_time_sec', 0):.4f}s")

    def _print_summary(self, result):
        self.stdout.write(self.style.SUCCESS('\n' + '=' * 60))
        self.stdout.write(self.style.SUCCESS('  ✅ SEMUA JOBS SELESAI'))
        self.stdout.write(self.style.SUCCESS('=' * 60))
        self.stdout.write(f"  Records diproses : {result['total_records_processed']:,}")
        self.stdout.write(f"  Total waktu      : {result['total_time_sec']:.4f}s")

        j1 = result['jobs']['job1_total_penjualan']
        j2 = result['jobs']['job2_produk_terlaris']
        j3 = result['jobs']['job3_revenue_kontribusi']

        self.stdout.write('\n  Job 1 — Total Penjualan:')
        self._print_stats(j1['stats'])

        self.stdout.write('\n  Job 2 — Produk Terlaris:')
        self._print_stats(j2['stats'])
        self.stdout.write(f"  Top produk: {j2['results'][0]['key'] if j2['results'] else '-'}")

        self.stdout.write('\n  Job 3 — Revenue Kontribusi:')
        self._print_stats(j3['stats'])
        self.stdout.write(f"  Total revenue: Rp {j3['total_revenue']:,.0f}")

        self.stdout.write(self.style.SUCCESS('\n  Lihat hasil di http://localhost:8000/mapreduce/'))
