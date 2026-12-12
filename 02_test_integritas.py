import json
import logging
from datetime import datetime, timezone
import psycopg2

from collector import get_db_connection, validate_and_parse, flush_batch

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("integrity_test.log", mode="w", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("integrity_test")


def get_row_count(conn):
    with conn.cursor() as cur:
        cur.execute("select count(*) from agg_trades;")
        return cur.fetchone()[0]


def run_tests():
    conn = get_db_connection()
    logger.info("============================================================")
    logger.info("PENGUJIAN INTEGRITAS DATA (DUPLIKASI & PAYLOAD TIDAK VALID)")
    logger.info("============================================================")

    count_awal = get_row_count(conn)
    logger.info("Jumlah baris awal pada tabel agg_trades: %d", count_awal)

    logger.info("\n--- UJI 1: PENGIRIMAN ULANG PAYLOAD YANG SAMA (DUPLIKASI) ---")
    with open("replay_sample.jsonl", "r", encoding="utf-8") as f:
        first_record = json.loads(f.readline())
    sample_payload = first_record["payload"]
    logger.info(
        "Mengambil 1 payload aktual yang sudah tersimpan: symbol=%s, agg_trade_id=%s, price=%s",
        sample_payload["s"], sample_payload["a"], sample_payload["p"]
    )

    row, err = validate_and_parse(sample_payload, datetime.now(timezone.utc))
    if err:
        logger.error("Payload sampel gagal diparse: %s", err)
    else:
        inserted, duplicated = flush_batch(conn, [row])
        count_setelah_uji1 = get_row_count(conn)
        logger.info("Hasil insert ulang -> Baru masuk: %d | Duplikat diabaikan: %d", inserted, duplicated)
        logger.info("Jumlah baris agg_trades setelah Uji 1: %d (Selisih: %d)", count_setelah_uji1, count_setelah_uji1 - count_awal)
        if inserted == 0 and duplicated == 1 and count_setelah_uji1 == count_awal:
            logger.info("STATUS UJI 1: LULUS (Kunci unik komposit & ON CONFLICT DO NOTHING mencegah duplikasi).")
        else:
            logger.warning("STATUS UJI 1: PERLU CEK ULANG.")

    logger.info("\n--- UJI 2A: PAYLOAD TIDAK VALID (LAPISAN VALIDASI KOLEKTOR) ---")
    invalid_payload_1 = {
        "s": "BTCUSDT",
        "a": 999999999991,
        "T": 1734000000000,
        "p": "-500.00",
        "q": "0.01000000",
        "m": True
    }
    invalid_payload_2 = {
        "s": "BTCUSDT",
        "a": 999999999992,
        "T": 1734000000000,
        "p": "90000.00"
    }

    for idx, bad_payload in enumerate([invalid_payload_1, invalid_payload_2], start=1):
        logger.info("Menguji payload tidak valid #%d: %s", idx, json.dumps(bad_payload))
        row_bad, err_bad = validate_and_parse(bad_payload, datetime.now(timezone.utc))
        if row_bad is None and err_bad is not None:
            logger.info("DITOLAK OLEH KOLEKTOR -> Alasan: %s", err_bad)
        else:
            logger.warning("Payload tidak valid lolos validasi!")

    count_setelah_uji2a = get_row_count(conn)
    logger.info("Jumlah baris agg_trades setelah Uji 2A: %d (Selisih: %d)", count_setelah_uji2a, count_setelah_uji2a - count_awal)

    logger.info("\n--- UJI 2B: PAYLOAD TIDAK VALID (LAPISAN CONSTRAINT POSTGRESQL) ---")
    logger.info("Mencoba INSERT langsung harga negatif (-500.00) ke PostgreSQL tanpa filter kolektor...")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                insert into agg_trades (
                    symbol, agg_trade_id, trade_time, received_at, price, quantity, is_buyer_maker
                )
                values (%s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    "BTCUSDT",
                    999999999999,
                    datetime.now(timezone.utc),
                    datetime.now(timezone.utc),
                    -500.00,
                    0.01,
                    True
                )
            )
        conn.commit()
        logger.warning("Data tidak valid lolos ke basis data!")
    except psycopg2.Error as db_err:
        conn.rollback()
        err_msg = str(db_err).strip().splitlines()[0]
        logger.info("DITOLAK OLEH POSTGRESQL -> %s", err_msg)

    count_akhir = get_row_count(conn)
    logger.info("Jumlah baris agg_trades akhir: %d (Total selisih dari awal: %d)", count_akhir, count_akhir - count_awal)
    if count_akhir == count_awal:
        logger.info("STATUS UJI 2: LULUS (Data tidak valid ditolak baik di kolektor maupun di constraint database).")

    logger.info("============================================================")
    logger.info("Log hasil pengujian tersimpan di: integrity_test.log")
    conn.close()


if __name__ == "__main__":
    run_tests()
