-- QUERY 1: ANALISIS LATENSI PENERIMAAN (JUMLAH SAMPEL, MEDIAN, P95)
select
    count(*) as total_samples,
    round(min(extract(epoch from (received_at - trade_time)) * 1000)::numeric, 2) as min_latency_ms,
    round(
        (percentile_cont(0.5) within group (
            order by extract(epoch from (received_at - trade_time)) * 1000
        ))::numeric,
        2
    ) as median_latency_ms,
    round(
        (percentile_cont(0.95) within group (
            order by extract(epoch from (received_at - trade_time)) * 1000
        ))::numeric,
        2
    ) as p95_latency_ms,
    round(max(extract(epoch from (received_at - trade_time)) * 1000)::numeric, 2) as max_latency_ms
from agg_trades;


-- QUERY 2: JUMLAH EVENT, VOLUME, DAN NILAI TRANSAKSI PER MENIT
select
    date_trunc('minute', trade_time) as minute_bucket,
    count(*) as event_count,
    round(sum(quantity), 6) as total_volume_btc,
    round(sum(price * quantity), 2) as total_trade_value_usdt,
    round(avg(price), 2) as avg_price_usdt
from agg_trades
group by date_trunc('minute', trade_time)
order by minute_bucket asc;


-- QUERY 3: DETEKSI LONJAKAN VOLUME (> 2x MEDIAN 5 MENIT LENGKAP SEBELUMNYA, MEDIAN POSITIF)
with minute_agg as (
    select
        date_trunc('minute', trade_time) as minute_bucket,
        count(*) as event_count,
        sum(quantity) as total_volume_btc,
        sum(price * quantity) as total_trade_value_usdt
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
        round(curr.total_volume_btc, 6) as total_volume_btc,
        round(curr.total_trade_value_usdt, 2) as total_trade_value_usdt,
        count(prev.minute_bucket) as prev_complete_minutes,
        round(
            (percentile_cont(0.5) within group (order by prev.total_volume_btc))::numeric,
            6
        ) as median_prev_5m_btc
    from complete_minutes curr
    left join complete_minutes prev
        on prev.minute_bucket >= curr.minute_bucket - interval '5 minutes'
       and prev.minute_bucket < curr.minute_bucket
    group by
        curr.minute_bucket,
        curr.event_count,
        curr.total_volume_btc,
        curr.total_trade_value_usdt
)
select
    minute_bucket,
    event_count,
    total_volume_btc,
    total_trade_value_usdt,
    prev_complete_minutes,
    median_prev_5m_btc,
    round((2 * median_prev_5m_btc), 6) as spike_threshold_btc,
    case
        when prev_complete_minutes = 5
         and median_prev_5m_btc > 0
         and total_volume_btc > (2 * median_prev_5m_btc)
        then true
        else false
    end as is_volume_spike
from with_baseline
order by minute_bucket asc;


-- QUERY 4: PEMBUATAN INDEKS RENTANG WAKTU (DIJALANKAN OTOMATIS SAAT BENCHMARK)
create index if not exists idx_agg_trades_symbol_trade_time
    on agg_trades (symbol, trade_time);
