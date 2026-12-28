-- Version 2, "Sale price check" (spec §13). The company, the broker and every sale are SYNTHETIC;
-- only the market prices they are compared with are real.
--
-- Idempotent on purpose: it runs once on an empty volume, and `make migrate` applies the same file
-- to a database that already holds data. Running it again changes nothing.

create schema if not exists treasury;
create schema if not exists ops;

-- ------------------------------------------------------------------ treasury.sales
-- One row per sale, first version wins. bucket_start = executed_at floored to the UTC minute: the
-- join key to candles_1m.
create table if not exists treasury.sales (
    sale_id      text        primary key,
    broker_id    text        not null,
    product_id   text        not null,
    quantity     numeric     not null check (quantity > 0),
    price        numeric     not null check (price > 0),
    executed_at  timestamptz not null,
    bucket_start timestamptz not null,
    data_label   text        not null check (data_label = 'synthetic'),
    received_at  timestamptz not null default now()
);
create index if not exists sales_bucket_start_idx on treasury.sales (bucket_start);

-- ------------------------------------------------------------------ treasury.sale_checks
-- One verdict per sale, never changed later (ADR-008). A sale without a row here is "pending":
-- pending is computed, never stored. The market_* columns hold the values the verdict used, so
-- they are null when no usable candle existed (reasons feed_gap and no_candle).
create table if not exists treasury.sale_checks (
    sale_id            text        primary key references treasury.sales (sale_id),
    status             text        not null check (status in ('fair', 'bad_price', 'unverifiable')),
    reason             text        check (reason in ('feed_gap', 'no_candle', 'thin_market')),
    market_vwap        numeric,
    market_low         numeric,
    market_high        numeric,
    market_trade_count int,
    loss_bps           numeric,
    loss_usd           numeric,
    limit_bps          numeric     not null,
    below_market_low   boolean,
    checked_at         timestamptz not null default now(),
    constraint sale_checks_reason_iff_unverifiable
        check ((status = 'unverifiable') = (reason is not null)),
    constraint sale_checks_loss_iff_judged
        check ((status = 'unverifiable') = (loss_bps is null)
           and (status = 'unverifiable') = (loss_usd is null))
);

-- ------------------------------------------------------------------ ops.feed_gaps
-- Periods without a market feed, for all products (ADR-009). Read from market.feed_gaps.v1.
create table if not exists ops.feed_gaps (
    started_at timestamptz not null,
    ended_at   timestamptz not null,
    gap_s      numeric     not null,
    cause      text        not null check (cause in ('reconnect', 'restart')),
    primary key (started_at, ended_at),
    constraint feed_gaps_ordered check (ended_at > started_at)
);

-- ------------------------------------------------------------------ ops.planted_sales
-- Answer key of the synthetic sales generator. Only the generator writes it; only drills,
-- calibration and tests read it. The checker must never see it.
create table if not exists ops.planted_sales (
    sale_id     text    primary key,
    planted_bad boolean not null,
    planted_bps numeric not null
);

-- ------------------------------------------------------------------ read access for Grafana
-- 002_grafana_ro.sh covers only the schemas public and ops.
grant usage on schema treasury to grafana_ro;
grant select on all tables in schema treasury, ops to grafana_ro;
alter default privileges in schema treasury grant select on tables to grafana_ro;
