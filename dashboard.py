import json
import os
import time
from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go
import psycopg2
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(
    page_title="Dashboard Pemantauan BTCUSDT Real-Time",
    layout="wide"
)


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "tubes_kripto"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "")
    )


def fetch_live_data():
    conn = get_db_connection()
    try:
        summary_sql = """
            select
                count(*) as total_events,
                coalesce(sum(quantity), 0) as total_volume_btc,
                coalesce(sum(price * quantity), 0) as total_value_usdt,
                min(trade_time) as earliest_trade,
                max(trade_time) as latest_trade,
                max(received_at) as latest_received
            from agg_trades;
        """
        summary_df = pd.read_sql_query(summary_sql, conn)

        minute_spike_sql = """
            with minute_agg as (
                select
                    date_trunc('minute', trade_time) as minute_bucket,
                    count(*) as event_count,
                    sum(quantity) as total_volume_btc,
                    sum(price * quantity) as total_trade_value_usdt,
                    avg(price) as avg_price_usdt
                from agg_trades
                group by date_trunc('minute', trade_time)
            ),
            complete_minutes as (
                select m.*
                from minute_agg m
                where exists (
                    select 1
                    from minute_agg prev_m
                    where prev_m.minute_bucket = m.minute_bucket - interval '1 minute'
                )
                  and exists (
                    select 1
                    from minute_agg next_m
                    where next_m.minute_bucket = m.minute_bucket + interval '1 minute'
                )
            ),
            with_baseline as (
                select
                    curr.minute_bucket,
                    curr.event_count,
                    curr.total_volume_btc,
                    curr.total_trade_value_usdt,
                    curr.avg_price_usdt,
                    count(prev.minute_bucket) as prev_complete_minutes,
                    percentile_cont(0.5) within group (order by prev.total_volume_btc) as median_prev_5m_btc
                from minute_agg curr
                left join complete_minutes prev
                    on prev.minute_bucket >= curr.minute_bucket - interval '5 minutes'
                   and prev.minute_bucket < curr.minute_bucket
                group by
                    curr.minute_bucket,
                    curr.event_count,
                    curr.total_volume_btc,
                    curr.total_trade_value_usdt,
                    curr.avg_price_usdt
            )
            select
                minute_bucket,
                event_count,
                round(total_volume_btc::numeric, 6) as total_volume_btc,
                round(total_trade_value_usdt::numeric, 2) as total_trade_value_usdt,
                round(avg_price_usdt::numeric, 2) as avg_price_usdt,
                prev_complete_minutes,
                round(median_prev_5m_btc::numeric, 6) as median_prev_5m_btc,
                round((2 * median_prev_5m_btc)::numeric, 6) as spike_threshold_btc,
                case
                    when prev_complete_minutes = 5
                     and median_prev_5m_btc > 0
                     and total_volume_btc > (2 * median_prev_5m_btc)
                    then true
                    else false
                end as is_volume_spike
            from with_baseline
            order by minute_bucket asc;
        """
        minute_df = pd.read_sql_query(minute_spike_sql, conn)

        logs_sql = """
            select
                log_id,
                event_type,
                disconnected_at,
                reconnected_at,
                downtime_seconds,
                detail,
                created_at
            from connection_logs
            order by log_id desc
            limit 8;
        """
        logs_df = pd.read_sql_query(logs_sql, conn)

        return summary_df, minute_df, logs_df, None
    except Exception as exc:
        return None, None, None, str(exc)
    finally:
        conn.close()


def fetch_replay_data(filepath="replay_sample.jsonl"):
    if not os.path.exists(filepath):
        return None, None, f"Berkas cadangan '{filepath}' tidak ditemukan."

    rows = []
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            rec = json.loads(line)
            p = rec["payload"]
            rows.append({
                "symbol": p["s"],
                "agg_trade_id": int(p["a"]),
                "trade_time": pd.to_datetime(int(p["T"]), unit="ms", utc=True),
                "received_at": pd.to_datetime(rec["captured_at_utc"], utc=True),
                "price": float(p["p"]),
                "quantity": float(p["q"])
            })

    df = pd.DataFrame(rows)
    df["trade_value"] = df["price"] * df["quantity"]
    df["minute_bucket"] = df["trade_time"].dt.floor("min")

    minute_df = (
        df.groupby("minute_bucket", as_index=False)
        .agg(
            event_count=("agg_trade_id", "count"),
            total_volume_btc=("quantity", "sum"),
            total_trade_value_usdt=("trade_value", "sum"),
            avg_price_usdt=("price", "mean")
        )
        .sort_values("minute_bucket")
    )
    minute_df["median_prev_5m_btc"] = minute_df["total_volume_btc"].shift(1).rolling(5, min_periods=5).median()
    minute_df["spike_threshold_btc"] = minute_df["median_prev_5m_btc"] * 2
    minute_df["is_volume_spike"] = (
        minute_df["median_prev_5m_btc"].notna()
        & (minute_df["median_prev_5m_btc"] > 0)
        & (minute_df["total_volume_btc"] > minute_df["spike_threshold_btc"])
    )

    summary_dict = {
        "total_events": len(df),
        "total_volume_btc": df["quantity"].sum(),
        "total_value_usdt": df["trade_value"].sum(),
        "latest_trade": df["trade_time"].max(),
        "latest_received": df["received_at"].max()
    }
    return summary_dict, minute_df, None


st.title("Pemantauan Arus Transaksi Pasar Kripto (BTCUSDT)")
st.caption("Sumber: Binance Spot WebSocket (btcusdt@aggTrade) | Penyimpanan: PostgreSQL")

with st.sidebar:
    st.header("Pengaturan Sumber")
    mode = st.radio(
        "Mode Tampilan Data",
        ["Live Database (PostgreSQL)", "Mode Replay Cadangan (replay_sample.jsonl)"]
    )
    auto_refresh = st.checkbox("Auto-Refresh setiap 5 detik (untuk Demo Live)", value=False)
    if st.button("Refresh Data Sekarang"):
        st.rerun()

now_utc = datetime.now(timezone.utc)

if mode == "Live Database (PostgreSQL)":
    summary_df, minute_df, logs_df, db_err = fetch_live_data()
    if db_err:
        st.error(f"Status Sumber: GAGAL TERHUBUNG KE BASIS DATA — {db_err}")
        st.stop()

    s = summary_df.iloc[0]
    latest_received = pd.to_datetime(s["latest_received"], utc=True)
    latest_trade = pd.to_datetime(s["latest_trade"], utc=True)
    age_seconds = (now_utc - latest_received.to_pydatetime()).total_seconds()

    if age_seconds <= 60:
        status_label = f"LIVE AKTIF (menerima data {age_seconds:.1f} detik lalu)"
        st.success(f"Status Sumber: {status_label} | Mode: Database PostgreSQL Langsung")
    else:
        age_min = age_seconds / 60.0
        status_label = f"SIAGA / KOLEKTOR BERHENTI (data terakhir masuk {age_min:.1f} menit lalu)"
        st.info(f"Status Sumber: {status_label} | Mode: Membaca Data Tersimpan di PostgreSQL")

    meta_col1, meta_col2, meta_col3 = st.columns(3)
    meta_col1.write(f"**Waktu Pembaruan Dashboard (UTC):** `{now_utc.strftime('%Y-%m-%d %H:%M:%S UTC')}`")
    meta_col2.write(f"**Transaksi Terakhir di DB (UTC):** `{latest_trade.strftime('%Y-%m-%d %H:%M:%S UTC')}`")
    meta_col3.write(f"**Penerimaan Kolektor Terakhir (UTC):** `{latest_received.strftime('%Y-%m-%d %H:%M:%S UTC')}`")

    spike_count = int(minute_df["is_volume_spike"].sum())

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Total Event Tersimpan", f"{int(s['total_events']):,}")
    k2.metric("Total Volume (BTC)", f"{float(s['total_volume_btc']):.4f} BTC")
    k3.metric("Total Nilai Transaksi (USDT)", f"${float(s['total_value_usdt']):,.2f}")
    k4.metric("Menit Lonjakan Volume", f"{spike_count} menit")

    st.divider()

    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("Volume per Menit & Deteksi Lonjakan (2x Median 5 Menit)")
        fig_vol = go.Figure()
        fig_vol.add_trace(go.Bar(
            x=minute_df["minute_bucket"],
            y=minute_df["total_volume_btc"],
            name="Volume (BTC)",
            marker_color=["#E53935" if sp else "#1E88E5" for sp in minute_df["is_volume_spike"]]
        ))
        fig_vol.add_trace(go.Scatter(
            x=minute_df["minute_bucket"],
            y=minute_df["spike_threshold_btc"],
            mode="lines",
            name="Ambang Lonjakan (2x Median 5m)",
            line=dict(color="#FB8C00", width=2, dash="dash")
        ))
        fig_vol.update_layout(
            xaxis_title="Menit (UTC)",
            yaxis_title="Volume (BTC)",
            height=380,
            legend=dict(orientation="h", yanchor="bottom", y=1.02)
        )
        st.plotly_chart(fig_vol, use_container_width=True)

    with col_right:
        st.subheader("Jumlah Event & Nilai Transaksi per Menit")
        fig_val = go.Figure()
        fig_val.add_trace(go.Scatter(
            x=minute_df["minute_bucket"],
            y=minute_df["total_trade_value_usdt"],
            mode="lines+markers",
            name="Nilai Transaksi (USDT)",
            line=dict(color="#43A047", width=2)
        ))
        fig_val.add_trace(go.Bar(
            x=minute_df["minute_bucket"],
            y=minute_df["event_count"],
            name="Jumlah Event",
            yaxis="y2",
            opacity=0.35,
            marker_color="#5E35B1"
        ))
        fig_val.update_layout(
            xaxis_title="Menit (UTC)",
            yaxis=dict(title="Nilai Transaksi (USDT)"),
            yaxis2=dict(title="Jumlah Event", overlaying="y", side="right"),
            height=380,
            legend=dict(orientation="h", yanchor="bottom", y=1.02)
        )
        st.plotly_chart(fig_val, use_container_width=True)

    st.subheader("Daftar Menit Terdeteksi Lonjakan Volume")
    spikes_df = minute_df[minute_df["is_volume_spike"] == True]
    if spikes_df.empty:
        st.write("Belum ada menit yang melampaui ambang 2x median 5 menit lengkap sebelumnya.")
    else:
        st.dataframe(spikes_df, use_container_width=True, hide_index=True)

    st.subheader("Rekap Agregasi Per Menit (Terbaru di Atas)")
    st.dataframe(minute_df.sort_values("minute_bucket", ascending=False), use_container_width=True, hide_index=True)

    st.subheader("Log Status Koneksi & Pemulihan (connection_logs)")
    st.dataframe(logs_df, use_container_width=True, hide_index=True)

else:
    st.warning(
        "MODE REPLAY CADANGAN AKTIF — Data bersumber dari arsip lokal 'replay_sample.jsonl' "
        "(500 event aktual berlabel replay_backup), bukan aliran WebSocket langsung."
    )
    summary_dict, minute_df, rep_err = fetch_replay_data()
    if rep_err:
        st.error(rep_err)
        st.stop()

    st.write(
        f"**Waktu Pembaruan Tampilan (UTC):** `{now_utc.strftime('%Y-%m-%d %H:%M:%S UTC')}` | "
        f"**Arsip Terakhir:** `{summary_dict['latest_trade'].strftime('%Y-%m-%d %H:%M:%S UTC')}`"
    )

    k1, k2, k3 = st.columns(3)
    k1.metric("Jumlah Event Replay", f"{summary_dict['total_events']:,}")
    k2.metric("Total Volume Replay (BTC)", f"{summary_dict['total_volume_btc']:.4f} BTC")
    k3.metric("Total Nilai Replay (USDT)", f"${summary_dict['total_value_usdt']:,.2f}")

    st.subheader("Ringkasan Per Menit (Mode Replay Berlabel)")
    st.dataframe(minute_df, use_container_width=True, hide_index=True)

if auto_refresh and mode == "Live Database (PostgreSQL)":
    time.sleep(5)
    st.rerun()
