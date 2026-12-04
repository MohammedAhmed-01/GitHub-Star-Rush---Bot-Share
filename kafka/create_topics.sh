#!/bin/sh
# create_topics.sh - creates the two Kafka topics (runs once, inside the kafka-init container)
# Environment variables: BOOTSTRAP, KEPT_TOPIC, DROPPED_TOPIC
set -e
KAFKA_BIN=/opt/kafka/bin

echo "Creating topic: $KEPT_TOPIC"
$KAFKA_BIN/kafka-topics.sh --create --if-not-exists \
  --topic "$KEPT_TOPIC" --bootstrap-server "$BOOTSTRAP" --partitions 3 --replication-factor 1

echo "Creating topic: $DROPPED_TOPIC"
$KAFKA_BIN/kafka-topics.sh --create --if-not-exists \
  --topic "$DROPPED_TOPIC" --bootstrap-server "$BOOTSTRAP" --partitions 1 --replication-factor 1

echo "Topics now in Kafka:"
$KAFKA_BIN/kafka-topics.sh --list --bootstrap-server "$BOOTSTRAP"
