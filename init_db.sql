create table agg_trades (
    symbol varchar(20) not null,
    agg_trade_id bigint not null,
    trade_time timestamptz not null,
    received_at timestamptz not null,
    price numeric(18, 8) not null,
    quantity numeric(18, 8) not null,
    is_buyer_maker boolean not null,
    constraint pk_agg_trades primary key (symbol, agg_trade_id),
    constraint chk_symbol_not_empty check (length(trim(symbol)) > 0),
    constraint chk_price_positive check (price > 0),
    constraint chk_quantity_positive check (quantity > 0)
);

create table connection_logs (
    log_id bigserial primary key,
    event_type varchar(30) not null,
    disconnected_at timestamptz,
    reconnected_at timestamptz,
    downtime_seconds numeric(10, 3),
    detail text,
    created_at timestamptz not null default current_timestamp
);
