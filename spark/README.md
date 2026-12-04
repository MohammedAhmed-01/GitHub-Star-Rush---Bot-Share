# Spark - process

**Version:** 3.5.1 (Scala 2.12), `local[*]` mode  |  **Spark UI:** http://localhost:4040  |  **Thrift Server:** `localhost:10000`

## Files (`spark/app/`)

| File | Purpose |
|------|---------|
| `config.py` | All settings (topics, window sizes, folders) read from `.env` |
| `transforms.py` | Explicit JSON schemas + the aggregation functions |
| `stream_job.py` | Main job: reads Kafka, prints tables, publishes views, starts the Thrift Server |

## The spark-submit command (already inside `docker-compose.yml`)

```bash
/opt/spark/bin/spark-submit --master "local[*]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/app/stream_job.py
```
Use the exact Spark version and Scala version of your build (`SPARK_VERSION`, `SCALA_VERSION` in `.env`).

## What the job does

1. `readStream.format("kafka")` on `github-stars` and `github-dropped` (`startingOffsets` from `.env`).
2. `value` is cast to string and parsed with `from_json` and an **explicit schema**.
3. `event_time` = `created_at` and a **10 minute watermark**.
4. Aggregations:

| Query | View name | Window | Columns |
|-------|-----------|--------|---------|
| `star_rush` | `star_rush`, `top_repos` | sliding 10 min / 1 min | `repo`, `star_count` |
| `bot_share` | `bot_share` | tumbling 1 min | `total_events`, `bot_events`, `human_events`, `bot_share_pct` |
| `event_mix` | `event_mix` | tumbling 5 min | `event_type`, `actor_type`, `events` |
| `dropped_events` | `dropped_events` | tumbling 1 min | `reason`, `dropped_events` |

5. Output mode `complete` (small tables; Superset needs the full table). `foreachBatch` then
   - prints a readable table in the console (`truncate=False`),
   - stores the result as a **global temp view** (`global_temp.<name>`),
   - writes a CSV snapshot to `data/output/` (`top_repos.csv`, `bot_share.csv`).
6. The **Thrift Server** is started inside the same application, so SQL clients can query the views.

Note: in `complete` mode Spark keeps all windows in memory (fine for a class project; for a long run use `update` mode with a database or files).

## Console output example

```
======================================================================
  TOP 10 REPOS BY STARS (last 10 min)   (micro-batch 3)
======================================================================
+----+-------------------+----------+
|rank|repo               |star_count|
+----+-------------------+----------+
|1   |demo-org/rocket-ui |4         |
|2   |demo-org/data-tools|3         |
|3   |demo-org/tiny-lib  |1         |
+----+-------------------+----------+
```

## Query the data yourself

Any SQL client (DBeaver "Apache Hive", beeline, Superset SQL Lab) on `localhost:10000`, no password:
```sql
SELECT * FROM global_temp.bot_share ORDER BY window_start DESC;
SELECT repo, MAX(star_count) AS stars FROM global_temp.star_rush GROUP BY repo ORDER BY stars DESC LIMIT 10;
```

## Checkpoints (restart test)

Each query saves its progress in `checkpoints/<query name>/`. After a restart (`docker compose restart spark`) Spark continues
from the saved Kafka offsets and state, and `startingOffsets` is ignored. To start from zero: `sh scripts/reset.sh`.

## Tests (no Kafka needed)

```bash
docker compose exec spark python3 /opt/tests/test_transforms.py
```
It compares the Spark numbers with the numbers expected from `tests/fixtures/sample_events.json`.

## Troubleshooting

- *Package download is slow at first start:* it is cached in `spark/.ivy2/` afterwards.
- *Port 10000 or 4040 already used:* change the left side of the port mapping in `docker-compose.yml`.
- *Container restarts in a loop:* `docker compose logs spark` and read the first error.
