-- Serving-layer schema (spec §5). Runs once, on an empty Timescale volume.
-- An existing database gets later additions from `make migrate` (see 003_treasury.sql).
-- All timestamps are timestamptz in UTC; Grafana converts for display.

create extension if not exists timescaledb;

-- ------------------------------------------------------------------ candles_1m
-- One row per (product, minute). Written only by the candles_1m Spark job through
-- INSERT ... ON CONFLICT (product_id, bucket_start) DO UPDATE, so a re-run micro-batch rewrites
-- the same row instead of adding one (FR-06).
-- last_event_time / last_ingest_time: newest exchange time and producer time of any trade in the
-- candle; latency = updated_at - last_event_time (ADR-003, NFR-01).
-- No CHECK constraints on the invariants on purpose: a violated invariant must show up in the
-- evidence SQL, not crash the stream by failing the whole upsert batch.
create table candles_1m (
    product_id       text        not null,
    bucket_start     timestamptz not null,
    open             numeric     not null,
    high             numeric     not null,
    low              numeric     not null,
    close            numeric     not null,
    volume           numeric     not null,
    vwap             numeric     not null,
    trade_count      int         not null,
    last_event_time  timestamptz not null,
    last_ingest_time timestamptz not null,
    updated_at       timestamptz not null default now(),
    primary key (product_id, bucket_start)
);
select create_hypertable('candles_1m', by_range('bucket_start', interval '1 day'));

-- ------------------------------------------------------------------ alerts
-- Natural key (product_id, bucket_start, alert_type): inserting the same alert twice is a no-op
-- (ON CONFLICT DO NOTHING RETURNING), so re-run batches never publish duplicates downstream.
create table alerts (
    alert_id     bigint      generated always as identity primary key,
    product_id   text        not null,
    bucket_start timestamptz not null,
    alert_type   text        not null,
    metric_value numeric     not null,
    threshold    numeric     not null,
    created_at   timestamptz not null default now(),
    constraint alerts_natural_key unique (product_id, bucket_start, alert_type)
);
create index alerts_bucket_start_idx on alerts (bucket_start desc);

-- ------------------------------------------------------------------ ops
create schema ops;

-- One row per StreamingQueryListener.onQueryProgress event (FR-08). Re-run batches after a crash
-- produce a second row with the same batch_id; that is evidence, not an error, so there is no
-- unique key on (query_name, batch_id).
-- max_offsets_behind_latest = the Kafka source metric maxOffsetsBehindLatest: the real lag, since
-- Spark never commits offsets to Kafka.
create table ops.stream_progress (
    id                        bigint      generated always as identity primary key,
    query_name                text        not null,
    run_id                    text,
    batch_id                  bigint      not null,
    input_rows                bigint,
    input_rows_per_s          double precision,
    processed_rows_per_s      double precision,
    batch_duration_ms         bigint,
    watermark                 timestamptz,
    rows_dropped_by_watermark bigint,
    max_offsets_behind_latest bigint,
    recorded_at               timestamptz not null
);
create index stream_progress_recorded_at_idx on ops.stream_progress (recorded_at desc);
create index stream_progress_query_idx on ops.stream_progress (query_name, recorded_at desc);
