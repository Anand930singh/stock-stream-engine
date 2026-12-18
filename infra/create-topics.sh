#!/usr/bin/env bash
set -euo pipefail

TOPIC="ticks"
PARTITIONS=12
BOOTSTRAP="localhost:9092"

echo "Creating topic '$TOPIC' with $PARTITIONS partitions..."

docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor 1

echo "Done. Topic details:"

docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --describe --topic "$TOPIC"