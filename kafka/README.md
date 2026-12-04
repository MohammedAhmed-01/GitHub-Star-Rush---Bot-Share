# Kafka - transport

**Broker (from your PC):** `localhost:9092`  |  **Inside Docker:** `kafka:29092`  |  **Web UI:** http://localhost:8081
**Version:** 3.8.0, one broker, KRaft mode (no ZooKeeper).

## Topics (created by `create_topics.sh` at startup)

| Topic | Partitions | Content |
|-------|-----------|---------|
| `github-stars` | 3 | Kept events, one JSON per message |
| `github-dropped` | 1 | Dropped events (id, type, reason, time) |

The commands used (also in `create_topics.sh`):
```bash
kafka-topics.sh --create --if-not-exists --topic github-stars   --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
kafka-topics.sh --create --if-not-exists --topic github-dropped --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
```

## Commands you will need

```bash
# List topics
docker exec gsr-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Console consumer = the "Kafka test" (shows what NiFi published)
sh scripts/check_kafka.sh github-stars 10
sh scripts/check_kafka.sh github-dropped 10

# How many messages? (end offset of each partition)
docker exec gsr-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic github-stars

# Delete a topic (then restart kafka-init to create it again)
docker exec gsr-kafka /opt/kafka/bin/kafka-topics.sh --delete --topic github-stars --bootstrap-server localhost:9092
```

## Why two listeners?
Containers talk to `kafka:29092`; your PC talks to `localhost:9092`. Each address is "advertised" on its own listener.
