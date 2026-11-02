#!/bin/sh
# Topics are created here, never auto-created. Safe to re-run.
set -eu
BOOT="${KAFKA_BOOTSTRAP:-kafka:9092}"
DAY=86400000
create() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOT" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config "retention.ms=$3"
}
create transactions.v1 6 $((7 * DAY))
create decisions.v1    6 $((1 * DAY))
create alerts.v1       3 $((7 * DAY))
create labels.v1       3 $((30 * DAY))
create dlq.v1          1 $((7 * DAY))
