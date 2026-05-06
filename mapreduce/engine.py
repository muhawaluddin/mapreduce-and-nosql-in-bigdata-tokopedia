"""
MapReduce Engine — Pure Python Implementation
Implementasi MapReduce untuk analisis data Tokopedia

Tujuan:
1. Menghitung total penjualan per produk
2. Mengidentifikasi produk terlaris
3. Menganalisis kontribusi tiap produk terhadap total revenue
"""

import time
import logging
from collections import defaultdict
from typing import List, Dict, Any, Callable, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
import math

logger = logging.getLogger(__name__)


# ============================================================
# PHASE 1 — MAPPER FUNCTIONS
# ============================================================

def mapper_total_penjualan(record: Dict) -> List[Tuple[str, int]]:
    """
    MAP: Emit (nama_produk, jumlah_terjual) untuk setiap record.
    
    Input : satu dokumen produk dari MongoDB
    Output: list of (key, value) pairs
    """
    key = record.get('product_name', 'Unknown')
    value = int(record.get('sold_count', 0) or 0)
    return [(key, value)]


def mapper_revenue(record: Dict) -> List[Tuple[str, float]]:
    """
    MAP: Emit (nama_produk, revenue) untuk setiap record.
    Revenue = harga * jumlah_terjual
    """
    key = record.get('product_name', 'Unknown')
    
    # Coba ambil dari price_numeric, price, atau harga_(idr)
    price_val = record.get('price_numeric')
    if not price_val:
        price_val = record.get('price')
        if not price_val:
            price_val = record.get('harga_(idr)', 0)
            
    price = _parse_price(price_val)
    sold = int(record.get('sold_count', 0) or 0)
    revenue = price * sold
    return [(key, revenue)]


def mapper_penjualan_per_kategori(record: Dict) -> List[Tuple[str, int]]:
    """
    MAP: Emit (kategori, jumlah_terjual) untuk analisis per kategori.
    """
    key = record.get('category', 'Uncategorized')
    value = int(record.get('sold_count', 0) or 0)
    return [(key, value)]


def mapper_rating_produk(record: Dict) -> List[Tuple[str, Tuple[float, int]]]:
    """
    MAP: Emit (nama_produk, (rating, count)) untuk rata-rata rating.
    """
    key = record.get('product_name', 'Unknown')
    rating = float(record.get('rating', 0) or 0)
    return [(key, (rating, 1))]


# ============================================================
# PHASE 2 — REDUCER FUNCTIONS
# ============================================================

def reducer_sum(key: str, values: List) -> Tuple[str, Any]:
    """
    REDUCE: Menjumlahkan semua nilai untuk key yang sama.
    Digunakan untuk total penjualan & revenue.
    """
    return (key, sum(values))


def reducer_avg_rating(key: str, values: List[Tuple[float, int]]) -> Tuple[str, float]:
    """
    REDUCE: Menghitung rata-rata rating dari list (rating, count).
    """
    total_rating = sum(r for r, _ in values)
    total_count = sum(c for _, c in values)
    avg = round(total_rating / total_count, 2) if total_count > 0 else 0
    return (key, avg)


# ============================================================
# CORE MapReduce ENGINE
# ============================================================

class MapReduceEngine:
    """
    Engine MapReduce dengan dukungan multi-threading (simulasi paralel).
    
    Tahapan:
    1. MAP    — transformasi setiap record
    2. SHUFFLE— group by key
    3. REDUCE — agregasi per key
    """

    def __init__(self, num_workers: int = 4):
        self.num_workers = num_workers
        self.stats = {}

    def run(
        self,
        data: List[Dict],
        mapper_fn: Callable,
        reducer_fn: Callable,
        job_name: str = "MapReduce Job",
    ) -> List[Dict]:
        """
        Eksekusi MapReduce penuh.
        
        Returns: list of {key, value, rank} hasil reduce
        """
        logger.info("🚀 [%s] Mulai MapReduce dengan %d records", job_name, len(data))
        start_time = time.time()

        # --- PHASE 1: MAP ---
        map_start = time.time()
        mapped_pairs = self._map_phase(data, mapper_fn)
        map_time = time.time() - map_start
        logger.info("  📌 MAP selesai: %d pairs dalam %.2fs", len(mapped_pairs), map_time)

        # --- PHASE 2: SHUFFLE & SORT ---
        shuffle_start = time.time()
        grouped = self._shuffle_phase(mapped_pairs)
        shuffle_time = time.time() - shuffle_start
        logger.info("  🔀 SHUFFLE selesai: %d keys dalam %.2fs", len(grouped), shuffle_time)

        # --- PHASE 3: REDUCE ---
        reduce_start = time.time()
        results = self._reduce_phase(grouped, reducer_fn)
        reduce_time = time.time() - reduce_start
        logger.info("  📊 REDUCE selesai: %d results dalam %.2fs", len(results), reduce_time)

        total_time = time.time() - start_time

        # Simpan statistik
        self.stats[job_name] = {
            'total_records': len(data),
            'total_pairs': len(mapped_pairs),
            'unique_keys': len(grouped),
            'output_records': len(results),
            'map_time_sec': round(map_time, 4),
            'shuffle_time_sec': round(shuffle_time, 4),
            'reduce_time_sec': round(reduce_time, 4),
            'total_time_sec': round(total_time, 4),
        }
        logger.info("✅ [%s] Selesai dalam %.2fs", job_name, total_time)

        return results

    def _map_phase(self, data: List[Dict], mapper_fn: Callable) -> List[Tuple]:
        """Eksekusi MAP secara paralel menggunakan ThreadPoolExecutor."""
        all_pairs = []

        # Bagi data ke chunks untuk tiap worker
        chunk_size = math.ceil(len(data) / self.num_workers)
        chunks = [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]

        with ThreadPoolExecutor(max_workers=self.num_workers) as executor:
            futures = {
                executor.submit(self._map_chunk, chunk, mapper_fn): idx
                for idx, chunk in enumerate(chunks)
            }
            for future in as_completed(futures):
                all_pairs.extend(future.result())

        return all_pairs

    def _map_chunk(self, chunk: List[Dict], mapper_fn: Callable) -> List[Tuple]:
        """Map satu chunk data."""
        pairs = []
        for record in chunk:
            try:
                pairs.extend(mapper_fn(record))
            except Exception as e:
                logger.warning("MAP error pada record: %s", e)
        return pairs

    def _shuffle_phase(self, pairs: List[Tuple]) -> Dict[str, List]:
        """Shuffle: group values berdasarkan key."""
        grouped = defaultdict(list)
        for key, value in pairs:
            grouped[key].append(value)
        return dict(grouped)

    def _reduce_phase(self, grouped: Dict, reducer_fn: Callable) -> List[Dict]:
        """Eksekusi REDUCE untuk setiap key."""
        results = []
        for key, values in grouped.items():
            try:
                _, result_value = reducer_fn(key, values)
                results.append({'key': key, 'value': result_value})
            except Exception as e:
                logger.warning("REDUCE error pada key '%s': %s", key, e)

        # Sort descending berdasarkan value
        results.sort(key=lambda x: x['value'], reverse=True)

        # Tambahkan rank
        for rank, item in enumerate(results, 1):
            item['rank'] = rank

        return results


# ============================================================
# HELPER
# ============================================================

def _parse_price(raw_price) -> float:
    """Parse harga dari berbagai format string/int ke float."""
    if raw_price is None:
        return 0.0
    if isinstance(raw_price, (int, float)):
        return float(raw_price)
    # Hapus karakter non-numerik: "Rp 1.500.000" -> 1500000
    cleaned = str(raw_price).replace('Rp', '').replace('.', '').replace(',', '.').strip()
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def calculate_revenue_contribution(results: List[Dict]) -> List[Dict]:
    """
    Hitung persentase kontribusi tiap produk terhadap total revenue.
    
    Tujuan: Menganalisis kontribusi tiap produk terhadap total revenue.
    """
    total = sum(item['value'] for item in results)
    if total == 0:
        return results

    cumulative = 0.0
    for item in results:
        contribution_pct = round((item['value'] / total) * 100, 4)
        cumulative += contribution_pct
        item['contribution_pct'] = contribution_pct
        item['cumulative_pct'] = round(cumulative, 4)
        item['total_revenue'] = total

    return results
