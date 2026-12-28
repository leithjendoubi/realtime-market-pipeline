#!/bin/sh
# One-shot: create the project topics explicitly (spec §5; auto-create is off on the broker).
# Idempotent: --if-not-exists on create, and retention is (re)applied on every run so the topic
# config always matches the spec even if a topic already existed.
set -eu

BIN=/opt/kafka/bin
DAY_MS=86400000

create() {
  topic="$1"; partitions="$2"; retention_ms="$3"
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 1 \
    --config "retention.ms=$retention_ms"
  "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$topic" --add-config "retention.ms=$retention_ms"
}

create "$TOPIC_TRADES" 3 $((7 * DAY_MS))
create "$TOPIC_DLQ"    1 $((14 * DAY_MS))
create "$TOPIC_ALERTS" 1 $((7 * DAY_MS))
create "$TOPIC_SALES"        1 $((7 * DAY_MS))
create "$TOPIC_SALES_DLQ"    1 $((14 * DAY_MS))
create "$TOPIC_PRICE_ALERTS" 1 $((7 * DAY_MS))
create "$TOPIC_FEED_GAPS"    1 $((7 * DAY_MS))

"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --exclude-internal
echo "kafka-init: done"
