#!/bin/sh
set -e

BROKER="${KAFKA_BOOTSTRAP:-redpanda:9092}"
echo "Waiting for Redpanda/Kafka broker at ${BROKER}..."
for i in $(seq 1 30); do
  if rpk cluster health --api-urls redpanda:9644 >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

create_topic() {
  NAME="$1"
  PARTS="$2"
  rpk topic create "$NAME" -p "$PARTS" -r 1 --brokers "$BROKER" 2>/dev/null || echo "Topic $NAME already exists"
}

create_topic "clickstream-events" 2
create_topic "recommendations" 2
create_topic "window-aggregations" 2
create_topic "late-events" 1
create_topic "dlq-events" 1

echo "Kafka topics initialized:"
rpk topic list --brokers "$BROKER"
