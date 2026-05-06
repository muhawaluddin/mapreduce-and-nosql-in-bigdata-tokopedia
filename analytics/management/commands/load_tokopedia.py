"""
Management Command: load_tokopedia
Usage: python manage.py load_tokopedia [--path /path/to/csv] [--kaggle]

Mendownload dataset Tokopedia dari Kaggle dan memuatnya ke MongoDB.
"""

import logging
from pathlib import Path
from django.core.management.base import BaseCommand

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = 'Load dataset Tokopedia dari Kaggle atau file CSV lokal ke MongoDB'

    def add_arguments(self, parser):
        parser.add_argument(
            '--kaggle',
            action='store_true',
            help='Download dataset dari Kaggle (memerlukan kagglehub)',
        )
        parser.add_argument(
            '--path',
            type=str,
            default='',
            help='Path ke file CSV atau direktori dataset lokal',
        )
        parser.add_argument(
            '--drop',
            action='store_true',
            help='Hapus collection MongoDB sebelum import',
        )

    def handle(self, *args, **options):
        import pandas as pd
        import time
        from analytics.views import _clean_and_prepare, _insert_to_mongodb, _create_indexes
        from config.mongodb import get_collection

        self.stdout.write(self.style.SUCCESS('=' * 60))
        self.stdout.write(self.style.SUCCESS('  📦 Tokopedia Dataset Loader'))
        self.stdout.write(self.style.SUCCESS('=' * 60))

        if options['drop']:
            get_collection('products').drop()
            self.stdout.write('🗑️  Collection products dihapus.')

        # === LOAD DARI KAGGLE ===
        if options['kaggle']:
            self._load_from_kaggle(options)
            return

        # === LOAD DARI PATH LOKAL ===
        if options['path']:
            self._load_from_path(options['path'])
            return

        self.stdout.write(self.style.ERROR(
            'Gunakan --kaggle untuk download dari Kaggle, '
            'atau --path /path/to/file.csv untuk file lokal.'
        ))

    def _load_from_kaggle(self, options):
        import kagglehub
        import pandas as pd
        from analytics.views import _clean_and_prepare, _insert_to_mongodb, _create_indexes
        from config.mongodb import get_collection

        self.stdout.write('📥 Mengunduh dataset dari Kaggle...')
        try:
            path = kagglehub.dataset_download(
                "pandaa12/indonesia-e-commerce-dataset-tokopedia-listings"
            )
            self.stdout.write(self.style.SUCCESS(f'✅ Dataset tersedia di: {path}'))
            self._process_directory(path)
        except Exception as e:
            self.stdout.write(self.style.ERROR(f'❌ Error: {e}'))

    def _load_from_path(self, path_str: str):
        p = Path(path_str)
        if p.is_file() and p.suffix == '.csv':
            self._process_csv(p)
        elif p.is_dir():
            self._process_directory(str(p))
        else:
            self.stdout.write(self.style.ERROR(f'Path tidak ditemukan atau bukan CSV: {path_str}'))

    def _process_directory(self, dir_path: str):
        import pandas as pd
        from analytics.views import _clean_and_prepare, _insert_to_mongodb, _create_indexes
        from config.mongodb import get_collection

        csv_files = list(Path(dir_path).glob('**/*.csv'))
        if not csv_files:
            self.stdout.write(self.style.ERROR('Tidak ada file CSV ditemukan.'))
            return

        total = 0
        for csv_path in csv_files:
            total += self._process_csv(csv_path)

        _create_indexes()
        self.stdout.write(self.style.SUCCESS(f'\n✅ Total {total} records diimport ke MongoDB.'))
        self.stdout.write('Sekarang jalankan MapReduce:')
        self.stdout.write(self.style.WARNING('  python manage.py run_mapreduce'))

    def _process_csv(self, csv_path: Path) -> int:
        import pandas as pd
        from analytics.views import _clean_and_prepare, _insert_to_mongodb

        self.stdout.write(f'  📄 Memproses: {csv_path.name} ...')
        try:
            df = pd.read_csv(csv_path, encoding='utf-8', on_bad_lines='skip')
            self.stdout.write(f'     Shape: {df.shape}')
            self.stdout.write(f'     Kolom: {list(df.columns)}')

            records = _clean_and_prepare(df, source_file=csv_path.name)
            count = _insert_to_mongodb(records)
            self.stdout.write(self.style.SUCCESS(f'     ✅ {count} records diimport'))
            return count
        except Exception as e:
            self.stdout.write(self.style.ERROR(f'     ❌ Error: {e}'))
            return 0
