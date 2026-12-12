import logging
import statistics
from datetime import timedelta

from collector import get_db_connection

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("benchmark_index.log", mode="w", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("benchmark_index")

RUNS = 15

RANGE_QUERY = """
    explain (analyze, format json)
    select
        date_trunc('minute', trade_time) as minute_bucket,
        count(*) as event_count,
        sum(quantity) as total_volume_btc,
        sum(price * quantity) as total_trade_value_usdt
    from agg_trades
    where symbol = %s
      and trade_time >= %s
      and trade_time < %s
    group by date_trunc('minute', trade_time)
    order by minute_bucket;
"""


def extract_scan_nodes(plan_node):
    nodes = []
    node_type = plan_node.get("Node Type", "")
    if "Scan" in node_type:
        nodes.append(node_type)
    for child in plan_node.get("Plans", []):
        nodes.extend(extract_scan_nodes(child))
    return nodes


def measure_query(conn, symbol, start_ts, end_ts, runs):
    times_ms = []
    scan_types = []
    with conn.cursor() as cur:
        cur.execute(RANGE_QUERY, (symbol, start_ts, end_ts))
        cur.fetchall()

        for _ in range(runs):
            cur.execute(RANGE_QUERY, (symbol, start_ts, end_ts))
            plan_json = cur.fetchone()[0][0]
            exec_time = float(plan_json["Execution Time"])
            times_ms.append(exec_time)
            scan_types = extract_scan_nodes(plan_json["Plan"])

    return {
        "times_ms": [round(t, 3) for t in times_ms],
        "median_ms": round(statistics.median(times_ms), 3),
        "min_ms": round(min(times_ms), 3),
        "max_ms": round(max(times_ms), 3),
        "scan_nodes": ", ".join(dict.fromkeys(scan_types))
    }


def run_benchmark():
    conn = get_db_connection()
    conn.autocommit = True

    with conn.cursor() as cur:
        cur.execute("select min(trade_time), count(*) from agg_trades;")
        earliest_ts, total_rows = cur.fetchone()

    start_window = earliest_ts + timedelta(minutes=10)
    end_window = start_window + timedelta(minutes=1)

    logger.info("==================================================================")
    logger.info("BENCHMARK KINERJA QUERY RENTANG WAKTU (SEBELUM VS SESUDAH INDEKS)")
    logger.info("==================================================================")
    logger.info("Total baris tabel agg_trades : %d baris", total_rows)
    logger.info("Rentang uji (1 menit tetap)  : %s s/d %s", start_window.isoformat(), end_window.isoformat())
    logger.info("Jumlah pengulangan per uji   : %d kali (menggunakan median)", RUNS)

    with conn.cursor() as cur:
        cur.execute("drop index if exists idx_agg_trades_symbol_trade_time;")
        cur.execute("analyze agg_trades;")

    before = measure_query(conn, "BTCUSDT", start_window, end_window, RUNS)
    logger.info("\n--- 1. SEBELUM INDEKS ---")
    logger.info("Strategi Scan Plan : %s", before["scan_nodes"])
    logger.info("Waktu 15 run (ms)  : %s", before["times_ms"])
    logger.info("Median Waktu (ms)  : %.3f ms (Min: %.3f | Max: %.3f)", before["median_ms"], before["min_ms"], before["max_ms"])

    with conn.cursor() as cur:
        cur.execute("create index idx_agg_trades_symbol_trade_time on agg_trades (symbol, trade_time);")
        cur.execute("analyze agg_trades;")

    after = measure_query(conn, "BTCUSDT", start_window, end_window, RUNS)
    logger.info("\n--- 2. SESUDAH INDEKS (idx_agg_trades_symbol_trade_time) ---")
    logger.info("Strategi Scan Plan : %s", after["scan_nodes"])
    logger.info("Waktu 15 run (ms)  : %s", after["times_ms"])
    logger.info("Median Waktu (ms)  : %.3f ms (Min: %.3f | Max: %.3f)", after["median_ms"], after["min_ms"], after["max_ms"])

    speedup = round(before["median_ms"] / after["median_ms"], 2) if after["median_ms"] > 0 else 0.0
    reduction_pct = round(((before["median_ms"] - after["median_ms"]) / before["median_ms"]) * 100.0, 2) if before["median_ms"] > 0 else 0.0

    logger.info("\n--- RINGKASAN PERBANDINGAN ---")
    logger.info("Percepatan (Speedup) : %.2fx lebih cepat", speedup)
    logger.info("Penurunan Latensi    : %.2f%%", reduction_pct)

    with conn.cursor() as cur:
        cur.execute("""
            select
                pg_relation_size('agg_trades') as table_bytes,
                pg_indexes_size('agg_trades') as index_bytes,
                pg_total_relation_size('agg_trades') as total_bytes,
                pg_size_pretty(pg_relation_size('agg_trades')) as table_pretty,
                pg_size_pretty(pg_indexes_size('agg_trades')) as index_pretty,
                pg_size_pretty(pg_total_relation_size('agg_trades')) as total_pretty
        """)
        table_b, index_b, total_b, table_p, index_p, total_p = cur.fetchone()

    bytes_per_row_table = table_b / total_rows
    bytes_per_row_total = total_b / total_rows
    events_per_sec = 12962 / (30.10 * 60.0)
    mb_per_hour = (events_per_sec * 3600 * bytes_per_row_total) / (1024 * 1024)
    mb_per_day = mb_per_hour * 24
    gb_per_month = (mb_per_day * 30) / 1024

    logger.info("\n--- ANALISIS DAMPAK LAJU EVENT TERHADAP PENYIMPANAN ---")
    logger.info("Ukuran Data Tabel (heap)     : %s (%.1f bytes/event)", table_p, bytes_per_row_table)
    logger.info("Ukuran Seluruh Indeks        : %s", index_p)
    logger.info("Total Penyimpanan (Tabel+Idx): %s (%.1f bytes/event)", total_p, bytes_per_row_total)
    logger.info("Laju Event Sesi 30 Menit     : %.2f event/detik", events_per_sec)
    logger.info("Proyeksi Penyimpanan / Jam   : %.2f MB", mb_per_hour)
    logger.info("Proyeksi Penyimpanan / Hari  : %.2f MB", mb_per_day)
    logger.info("Proyeksi Penyimpanan / Bulan : %.2f GB (asumsi 30 hari stabil)", gb_per_month)
    logger.info("==================================================================")
    logger.info("Log hasil benchmark tersimpan di: benchmark_index.log")

    conn.close()


if __name__ == "__main__":
    run_benchmark()
