-- NFR-01 end-to-end latency (ADR-003): exchange trade time -> candle row visible in TimescaleDB.
-- One sample per candle = its most recent upsert: updated_at - last_event_time.
-- Window: candles whose minute started in the last 60 minutes (parameter: minutes).
select count(*)                                                                        as candles,
       round(percentile_cont(0.50) within group (order by extract(epoch from updated_at - last_event_time))::numeric, 3) as p50_s,
       round(percentile_cont(0.95) within group (order by extract(epoch from updated_at - last_event_time))::numeric, 3) as p95_s,
       round(max(extract(epoch from updated_at - last_event_time))::numeric, 3)        as max_s,
       min(bucket_start)                                                               as from_minute,
       max(bucket_start)                                                               as to_minute
from candles_1m
where bucket_start >= now() - make_interval(mins => %(minutes)s);
