#!/bin/sh
# Idempotent Kafka topic provisioning for OrchHub (single broker, KRaft). Safe to run any number of times:
#   - creates the six topics if missing (--if-not-exists), 3 partitions, replication factor 1;
#   - converges per-topic retention to the configured values every run (kafka-configs --alter);
#   - never deletes topics or data and never lowers a partition count.
# Runs inside the apache/kafka image (the compose `kafka-init` service) or standalone:
#   docker compose run --rm kafka-init
# Configuration (environment, defaults in brackets):
#   KAFKA_BOOTSTRAP [kafka:9092]  KAFKA_PARTITIONS [3]  KAFKA_REPLICATION_FACTOR [1]
#   KAFKA_RETENTION_DAYS [7]      KAFKA_DLQ_RETENTION_DAYS [30]   KAFKA_RETENTION_BYTES [-1 = unlimited, per partition]
set -eu
BOOT="${KAFKA_BOOTSTRAP:-kafka:9092}"
PARTS="${KAFKA_PARTITIONS:-3}"
RF="${KAFKA_REPLICATION_FACTOR:-1}"
DAYS="${KAFKA_RETENTION_DAYS:-7}"
DLQ_DAYS="${KAFKA_DLQ_RETENTION_DAYS:-30}"
BYTES="${KAFKA_RETENTION_BYTES:--1}"
BIN="${KAFKA_BIN:-/opt/kafka/bin}"

for t in orchhub.gateway.v1 orchhub.orchestration.v1 orchhub.integrations.v1 orchhub.ai.v1 orchhub.applications.v1 orchhub.dlq.v1; do
  d="$DAYS"
  [ "$t" = "orchhub.dlq.v1" ] && d="$DLQ_DAYS"
  ms=$((d * 86400000))
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --create --if-not-exists --topic "$t" \
    --partitions "$PARTS" --replication-factor "$RF" --config "retention.ms=$ms" --config "retention.bytes=$BYTES"
  # metadata for a just-created topic can lag briefly: retry the alter a few times
  n=0
  until "$BIN/kafka-configs.sh" --bootstrap-server "$BOOT" --alter --entity-type topics --entity-name "$t" \
    --add-config "retention.ms=$ms,retention.bytes=$BYTES"; do
    n=$((n + 1)); [ "$n" -ge 10 ] && { echo "could not set retention on $t" >&2; exit 1; }
    sleep 2
  done
  have=$("$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --describe --topic "$t" 2>/dev/null | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p' | head -1 || true)
  [ -n "$have" ] && [ "$have" != "$PARTS" ] && echo "WARNING: $t has $have partitions (configured $PARTS); partition counts are never changed automatically" >&2
  echo "topic $t ready (retention ${d}d, retention.bytes=$BYTES)"
done
