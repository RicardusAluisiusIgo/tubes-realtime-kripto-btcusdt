import argparse
import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
import websockets

load_dotenv()

WS_URL = "wss://data-stream.binance.vision:443/ws/btcusdt@aggTrade"
BATCH_SIZE = 100
FLUSH_INTERVAL_SEC = 1.0
REPLAY_LIMIT = 500

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("collector_session.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("crypto_collector")


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "tubes_kripto"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "")
    )


def validate_and_parse(raw_msg, received_at):
    try:
        data = json.loads(raw_msg) if isinstance(raw_msg, str) else raw_msg
        if not isinstance(data, dict):
            return None, "Payload bukan objek JSON"

        required_fields = ("s", "a", "T", "p", "q", "m")
        for field in required_fields:
            if field not in data or data[field] is None:
                return None, f"Field wajib '{field}' tidak ditemukan atau null"

        symbol = str(data["s"]).strip()
        if not symbol:
            return None, "Symbol kosong"

        agg_trade_id = int(data["a"])
        trade_time_ms = int(data["T"])
        if agg_trade_id < 0 or trade_time_ms <= 0:
            return None, "ID event atau timestamp tidak valid"

        price = Decimal(str(data["p"]))
        quantity = Decimal(str(data["q"]))
        if price <= 0 or quantity <= 0:
            return None, f"Harga ({price}) atau kuantitas ({quantity}) tidak positif"

        if not isinstance(data["m"], bool):
            return None, "Field 'm' bukan boolean"

        trade_time = datetime.fromtimestamp(trade_time_ms / 1000.0, tz=timezone.utc)
        row = (symbol, agg_trade_id, trade_time, received_at, price, quantity, data["m"])
        return row, None
    except (ValueError, TypeError, InvalidOperation, json.JSONDecodeError) as exc:
        return None, f"Gagal parsing payload: {exc}"


def flush_batch(conn, batch):
    if not batch:
        return 0, 0
    sql = """
        insert into agg_trades (
            symbol, agg_trade_id, trade_time, received_at, price, quantity, is_buyer_maker
        )
        values %s
        on conflict (symbol, agg_trade_id) do nothing
        returning 1
    """
    with conn.cursor() as cur:
        inserted_rows = execute_values(cur, sql, batch, fetch=True)
    conn.commit()
    inserted_count = len(inserted_rows)
    duplicate_count = len(batch) - inserted_count
    return inserted_count, duplicate_count


def log_connection_event(conn, event_type, disconnected_at, reconnected_at, downtime_sec, detail):
    sql = """
        insert into connection_logs (
            event_type, disconnected_at, reconnected_at, downtime_seconds, detail
        )
        values (%s, %s, %s, %s, %s)
    """
    with conn.cursor() as cur:
        cur.execute(sql, (event_type, disconnected_at, reconnected_at, downtime_sec, detail))
    conn.commit()


async def run_collector(duration_minutes, save_replay=True):
    conn = get_db_connection()
    logger.info("Koneksi PostgreSQL ke database '%s' BERHASIL.", os.getenv("DB_NAME"))

    start_utc = datetime.now(timezone.utc)
    start_mono = time.monotonic()
    end_mono = start_mono + (duration_minutes * 60)

    stats = {
        "session_start_utc": start_utc.isoformat(),
        "target_duration_minutes": duration_minutes,
        "total_events_received": 0,
        "total_unique_inserted": 0,
        "total_duplicates_ignored": 0,
        "total_invalid_rejected": 0,
        "total_reconnects": 0
    }

    batch = []
    last_flush = time.monotonic()
    last_progress = time.monotonic()
    replay_count = 0
    disconnected_at = None

    replay_file = open("replay_sample.jsonl", "w", encoding="utf-8") if save_replay else None

    try:
        while time.monotonic() < end_mono:
            try:
                async with websockets.connect(
                    WS_URL,
                    ping_interval=20,
                    ping_timeout=10,
                    open_timeout=15
                ) as ws:
                    now_utc = datetime.now(timezone.utc)
                    if disconnected_at is not None:
                        downtime = round((now_utc - disconnected_at).total_seconds(), 3)
                        stats["total_reconnects"] += 1
                        log_connection_event(
                            conn, "RECONNECT", disconnected_at, now_utc, downtime,
                            "Berhasil tersambung kembali ke WebSocket Binance"
                        )
                        logger.info("RECONNECT BERHASIL | Durasi jeda: %.3f detik", downtime)
                        disconnected_at = None
                    else:
                        log_connection_event(
                            conn, "CONNECT", None, now_utc, 0.0,
                            f"Sesi akuisisi dimulai (target {duration_minutes} menit)"
                        )
                        logger.info("Terhubung ke %s | Target durasi: %.1f menit", WS_URL, duration_minutes)

                    while time.monotonic() < end_mono:
                        remaining = end_mono - time.monotonic()
                        timeout_sec = min(10.0, max(0.5, remaining))
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=timeout_sec)
                        received_at = datetime.now(timezone.utc)
                        stats["total_events_received"] += 1

                        if replay_file and replay_count < REPLAY_LIMIT:
                            replay_record = {
                                "source_mode": "replay_backup",
                                "captured_at_utc": received_at.isoformat(),
                                "payload": json.loads(raw_msg)
                            }
                            replay_file.write(json.dumps(replay_record) + "\n")
                            replay_count += 1

                        row, err = validate_and_parse(raw_msg, received_at)
                        if err:
                            stats["total_invalid_rejected"] += 1
                            logger.warning("Payload ditolak: %s", err)
                        else:
                            batch.append(row)

                        now_mono = time.monotonic()
                        if len(batch) >= BATCH_SIZE or (now_mono - last_flush) >= FLUSH_INTERVAL_SEC:
                            ins, dup = flush_batch(conn, batch)
                            stats["total_unique_inserted"] += ins
                            stats["total_duplicates_ignored"] += dup
                            batch.clear()
                            last_flush = now_mono

                        if (now_mono - last_progress) >= 30.0:
                            elapsed_min = (now_mono - start_mono) / 60.0
                            logger.info(
                                "PROGRES %.1f/%.1f menit | Diterima: %d | Tersimpan Unik: %d | Duplikat: %d | Invalid: %d | Reconnect: %d",
                                elapsed_min, duration_minutes,
                                stats["total_events_received"],
                                stats["total_unique_inserted"],
                                stats["total_duplicates_ignored"],
                                stats["total_invalid_rejected"],
                                stats["total_reconnects"]
                            )
                            last_progress = now_mono

            except (websockets.exceptions.ConnectionClosed, OSError, asyncio.TimeoutError) as exc:
                if time.monotonic() >= end_mono:
                    break
                if batch:
                    ins, dup = flush_batch(conn, batch)
                    stats["total_unique_inserted"] += ins
                    stats["total_duplicates_ignored"] += dup
                    batch.clear()
                if disconnected_at is None:
                    disconnected_at = datetime.now(timezone.utc)
                    log_connection_event(
                        conn, "DISCONNECT", disconnected_at, None, None,
                        f"Koneksi terputus: {type(exc).__name__} - {exc}"
                    )
                    logger.warning("KONEKSI TERPUTUS (%s). Mencoba menyambung ulang dalam 3 detik...", exc)
                await asyncio.sleep(3)

    except KeyboardInterrupt:
        logger.info("Dihentikan manual oleh pengguna (Ctrl+C).")
    finally:
        if batch:
            ins, dup = flush_batch(conn, batch)
            stats["total_unique_inserted"] += ins
            stats["total_duplicates_ignored"] += dup
            batch.clear()

        if replay_file:
            replay_file.close()

        end_utc = datetime.now(timezone.utc)
        actual_minutes = round((end_utc - start_utc).total_seconds() / 60.0, 2)
        stats["session_end_utc"] = end_utc.isoformat()
        stats["actual_duration_minutes"] = actual_minutes
        stats["replay_samples_saved"] = replay_count

        log_connection_event(
            conn, "SESSION_END", None, end_utc, 0.0,
            f"Sesi selesai ({actual_minutes} menit). Diterima={stats['total_events_received']}, Unik={stats['total_unique_inserted']}"
        )
        conn.close()

        with open("session_summary.json", "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=2)

        logger.info("========================================================")
        logger.info("RINGKASAN SESI AKUISISI LANGSUNG")
        logger.info("Mulai (UTC)         : %s", stats["session_start_utc"])
        logger.info("Selesai (UTC)       : %s", stats["session_end_utc"])
        logger.info("Durasi Aktual       : %.2f menit", actual_minutes)
        logger.info("Total Event Diterima: %d", stats["total_events_received"])
        logger.info("Total Unik Tersimpan: %d", stats["total_unique_inserted"])
        logger.info("Duplikat Diabaikan  : %d", stats["total_duplicates_ignored"])
        logger.info("Payload Invalid     : %d", stats["total_invalid_rejected"])
        logger.info("Jumlah Reconnect    : %d", stats["total_reconnects"])
        logger.info("Sampel Replay       : %d event (replay_sample.jsonl)", replay_count)
        logger.info("========================================================")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kolektor WebSocket Binance BTCUSDT aggTrade")
    parser.add_argument("--minutes", type=float, default=30.0, help="Durasi sesi akuisisi dalam menit")
    parser.add_argument("--no-replay", action="store_true", help="Jangan timpa file replay_sample.jsonl")
    args = parser.parse_args()
    asyncio.run(run_collector(duration_minutes=args.minutes, save_replay=not args.no_replay))
