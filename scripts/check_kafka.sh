#!/bin/sh
# check_kafka.sh - shows what is inside the Kafka topics (the "Kafka test")
# Use:  sh scripts/check_kafka.sh                  -> kept topic, 10 messages
#       sh scripts/check_kafka.sh github-dropped   -> dropped topic
TOPIC=${1:-github-stars}
MAX=${2:-10}
docker exec gsr-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning \
  --max-messages "$MAX" --timeout-ms 15000

echo "--- total messages in $TOPIC (per partition: end offsets) ---"
docker exec gsr-kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC"
