# Apache Spark - the real-time analytics engine

Spark is the **third stage** of the pipeline. It reads the Kafka topics continuously (Structured Streaming), calculates the statistics, prints a live report, and serves the results to Superset.

```
GitHub API ──► NiFi ──► Kafka ──► Spark ──► Superset
                                 (you are here)
```

## What Spark does in this project

1. **Reads** the topics `github-stars` and `github-dropped` from Kafka.
2. **Parses** the JSON with an explicit schema (Spark never guesses the structure).
3. **Calculates** the results with windows (see the table below).
4. **Prints** one clean live report in the console.
5. **Publishes** every result as a table in Spark memory (global temp views). 
6. **Starts the Spark Thrift Server** (port 10000) inside the same job, so Superset can run SQL on those tables. No database is needed.
7. **Saves** CSV snapshots in `data/output/`.

## The results

| Result (view) | What it contains | Window |
|---|---|---|
| `star_rush` | Stars per repository | Sliding: 60 min, moves every 1 min |
| `top_repos` | Top 10 repos of the latest window | from `star_rush` |
| `top_repos_all` | Top 10 repos by stars since the job started | none (all time) |
| `hot_repos` | Top 10 most active repos with bot / human split | none (all time) |
| `repo_count` | Number of different repos seen | none |
| `bot_share` | Bot share of all kept events | Tumbling: 1 min |
| `event_mix` | Events per type, bot / human | Tumbling: 5 min |
| `dropped_events` | Records NiFi dropped, per reason | Tumbling: 1 min |

All views are read with `SELECT * FROM global_temp.<name>`.

## Files in `spark/app/`

| File | Purpose |
|---|---|
| `stream_job.py` | The main job: Kafka input, streaming queries, console report, views, CSV, Thrift Server |
| `transforms.py` | The logic only: JSON parsing and the aggregations (no I/O) |
| `config.py` | All settings in one place (read from environment variables) |
| `log4j2.properties` | Hides Spark and Kafka log noise, so the console shows only our tables |

## The console report

Every `REPORT_INTERVAL_SEC` seconds (default 20) Spark prints one report with 7 tables in a fixed order:

`OVERVIEW` -> `1/6 STAR RUSH` -> `2/6 STAR LEADERBOARD` -> `3/6 HOT REPOSITORIES` -> `4/6 BOT SHARE PER MINUTE` -> `5/6 EVENT TYPES` -> `6/6 DATA QUALITY`

Watch it:
```bash
docker compose logs -f --tail=0 spark
```
The same clean output is saved in `data/output/spark_console.log`.

## Output files (`data/output/`)

`top_repos.csv`, `top_repos_all.csv`, `hot_repos.csv`, `bot_share.csv`, `spark_console.log`

## Settings (`.env`)

| Variable | Default | Meaning |
|---|---|---|
| `STAR_WINDOW_MIN` | `60` | Length of the star window (minutes) |
| `STAR_SLIDE_MIN` | `1` | How often the star window moves |
| `BOT_WINDOW_MIN` | `1` | Window of the bot share |
| `MIX_WINDOW_MIN` | `5` | Window of the event types |
| `WATERMARK_MIN` | `10` | How late an event may arrive |
| `TRIGGER_INTERVAL` | `10 seconds` | How often Spark runs a micro-batch |
| `REPORT_INTERVAL_SEC` | `20` | How often the console report is printed |
| `STARTING_OFFSETS` | `earliest` | `earliest` = replay all Kafka data, `latest` = only new data |
| `THRIFT_PORT` | `10000` | Port of the Thrift Server |

After changing a value: `docker compose up -d spark`.

## Open Spark

- Spark UI: http://localhost:4040 (queries, batches, speed)
- Thrift Server (for Superset): `spark:10000` inside Docker

## Why does "Top 10 by stars" show only one repo?

GitHub's public events feed is a **small sample**. Only about 2 of 100 events are stars (`WatchEvent`). So a short window holds almost no stars. This is why we use a 60 minute window, and also the all-time leaderboard and the "hot repos" table (which always has data).

## Common problems

| Problem | Fix |
|---|---|
| The console is full of Java stack traces | Harmless Kafka shutdown messages. `log4j2.properties` and the `grep` filter in `docker-compose.yml` hide them. |
| No tables / no data | Check that Kafka topics have messages and NiFi is running. |
| Spark fails after Kafka was reset | Delete `checkpoints/` (use `start_all.sh`, it does it). |
| I changed `config.py` | Restart: `docker compose up -d spark` |
