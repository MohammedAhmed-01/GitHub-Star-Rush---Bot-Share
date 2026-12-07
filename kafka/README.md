# Apache Kafka - the message buffer

Kafka is the **middle stage** of the pipeline. NiFi writes messages into it, and Spark reads messages from it.

```
GitHub API ──► NiFi ──► Kafka ──► Spark ──► Superset
                       (you are here)
```

## What Kafka does in this project

- It **stores** every message that NiFi publishes, in order, for some time.
- It **separates** NiFi from Spark. If Spark is stopped or restarted, no data is lost: when Spark starts again it continues from where it stopped.
- It lets Spark **replay** all old messages (`STARTING_OFFSETS=earliest`).

Kafka has no code of our own in this project. It only runs as a Docker service.

## Topics

| Topic | Written by | Read by | Content |
|---|---|---|---|
| `github-stars` | NiFi (kept events) | Spark | One JSON per kept event: `event_id, event_type, repo, is_bot, is_star, created_at` |
| `github-dropped` | NiFi (dropped events) | Spark | One JSON per dropped event: `event_id, event_type, reason, created_at` |

The message key is the `event_id`.

## Addresses

| Where you are | Address |
|---|---|
| Inside Docker (NiFi, Spark) | `kafka:29092` |
| From your computer | see the `ports:` of the `kafka` service in `docker-compose.yml` |

The address inside Docker is set by `KAFKA_BOOTSTRAP` in `.env`.

## Useful commands

The path of the Kafka scripts depends on the image. For the `apache/kafka` image they are in `/opt/kafka/bin/`. Adjust if your image is different.

```bash
# list the topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

# read the last messages of the kept topic
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic github-stars --from-beginning --max-messages 5

# count the messages (end offsets) of a topic
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka:29092 --topic github-stars
```

Check that the service is running:
```bash
docker compose ps kafka
docker compose logs --tail=30 kafka
```

## Important notes

- Kafka data lives in a Docker volume. `docker compose down -v` **deletes it** (clean start). `docker compose down` keeps it.
- After deleting Kafka data, also delete the Spark checkpoints (`start_all.sh` does this for you). Otherwise Spark expects offsets that no longer exist.
- If Spark shows no data, first check that the topics have messages (second command above).
