# GitHub Star Rush & Bot Share

A real-time data pipeline (project idea no. 9). It finds the GitHub repositories that
get stars fastest and measures how much GitHub activity comes from **bot accounts**.

```
 GitHub public      Apache NiFi        Apache Kafka       Spark Structured      Spark Thrift      Apache
 events API   --->  ingest + filter -> 2 topics      ---> Streaming (PySpark) -> Server (SQL)  -> Superset
 (live or saved)    (1.28.1)           github-stars        + console tables      port 10000        dashboard
                                       github-dropped      + CSV in Output/
```

No database is used. Spark keeps its result tables in memory and **Superset reads them
directly from Spark** through the Spark Thrift Server.

## 1. Open these links (after starting)

| Tool | URL on your PC | Login | What you see |
|------|----------------|-------|--------------|
| **Superset** (dashboard) | http://localhost:8088 | `admin` / `admin` | The live dashboard |
| **NiFi** | http://localhost:8080/nifi | none | The flow canvas |
| **Kafka UI** | http://localhost:8081 | none | Topics and messages |
| **Spark UI** | http://localhost:4040 | none | Streaming queries (tab "Structured Streaming") |
| **Spark Thrift Server** | `localhost:10000` | none | SQL connection (DBeaver, beeline, Superset) |
| **Kafka broker** | `localhost:9092` | none | For console consumer / your own clients |

Direct dashboard link: http://localhost:8088/superset/dashboard/github-star-rush/

## 2. Quick start

You need **Docker Desktop** (Windows: with WSL2) with about 6 GB RAM free. Nothing else.

```bash
# 1) Make the shared folders writable (Linux / macOS / WSL2; skip on Docker Desktop for Windows)
chmod -R 777 data checkpoints nifi/flow-export

# 2) Start everything (first start downloads images: 5-10 minutes)
docker compose up -d --build

# 3) Watch the Spark console output (the readable tables)
docker compose logs -f spark
```

What happens by itself, in order:
1. Kafka starts and `kafka-init` creates the 2 topics.
2. NiFi starts (about 2 min) and `nifi-deployer` builds + starts the whole flow.
3. Spark starts, downloads the Kafka package, starts the Thrift Server and the 4 streaming queries.
4. Superset starts and `superset-setup` waits for Spark, then builds the dashboard.

Check progress: `docker compose ps` and `docker compose logs superset-setup`.
When `superset-setup` prints **DONE**, open the dashboard. Data appears after the first
GitHub poll (up to 2 minutes) and the first Spark micro-batch (10 seconds).

Stop: `docker compose down`  |  Clean restart: `sh scripts/reset.sh`

**No internet / API problem?** Use the fallback, see `docs/TESTING.md` section "Fallback".

## 3. Folder structure

```
github-star-rush/
├── docker-compose.yml        All tools in Docker (one command)
├── .env                      All settings (topics, window lengths, poll rate, filter list)
├── README.md                 This file
├── nifi/                     INGEST + FILTER
│   ├── README.md
│   ├── deploy_flow.py        Builds the NiFi flow through the REST API
│   └── flow-export/          Exported flow definition (JSON)  <- deliverable
├── kafka/                    TRANSPORT
│   ├── README.md
│   └── create_topics.sh
├── spark/                    PROCESS
│   ├── README.md
│   └── app/
│       ├── config.py         Settings (windows, topics, folders)
│       ├── transforms.py     Schemas + aggregations
│       └── stream_job.py     Main job (Kafka -> console + Thrift Server)
├── superset/                 DASHBOARD
│   ├── README.md
│   ├── Dockerfile            Superset + Spark driver (PyHive)
│   ├── superset_config.py
│   ├── entrypoint.sh
│   └── create_dashboard.py   Connects to Spark, builds datasets, charts, dashboard
├── data/
│   ├── input/                INPUT: files that NiFi GetFile reads (fallback / tests)
│   ├── output/               OUTPUT: console log + CSV snapshots written by Spark
│   └── recorded/             Real GitHub responses you saved (scripts/save_fallback.sh)
├── checkpoints/              CHECKPOINT: Spark query progress (restart test)
├── tests/                    Spark logic tests + test fixture
├── scripts/                  Helper scripts (check Kafka, save fallback, reset, expected counts)
└── docs/                     ARCHITECTURE.md, TESTING.md
```

## 4. How each stage works

**NiFi (4 marks: ingestion and filtering)** - polls `https://api.github.com/events` every
2 minutes, splits the JSON array into one event per FlowFile, removes duplicates
(`DetectDuplicate`), flags bots (`login` ends with `[bot]`) and stars (`WatchEvent`),
then `RouteOnAttribute` filters:
- rule from the card: stars (`WatchEvent`) are separated from other events and bots are flagged
- **our own rule:** keep only 8 developer-activity event types and require a repository name
  (why: see `docs/ARCHITECTURE.md`)

Kept events go to topic `github-stars`. Dropped ones (duplicates and not relevant) go to topic
`github-dropped` as tiny records (id, type, reason, time) so we can **show how many are kept and dropped**.

**Kafka (3 marks: publish)** - one JSON record per message. Check with `sh scripts/check_kafka.sh`.

**Spark (3 marks: process)** - reads both topics with an explicit schema and computes:
| Result | Window | Meaning |
|--------|--------|---------|
| `star_rush` + `top_repos` | sliding 10 min, moves every 1 min | Stars per repository |
| `bot_share` | 1 min | Bot events / all events in % |
| `event_mix` | 5 min | Event types split Bot / Human |
| `dropped_events` | 1 min | Records dropped by NiFi |

A watermark of 10 minutes is set on every stream. Output mode is `complete` (the tables are small and
Superset needs the full table); `foreachBatch` prints a readable table and saves the result as a
Spark global temp view.

**Superset (dashboard)** - connects to Spark with `hive://superset@spark:10000/default?auth=NOSASL`
and reads the views with SQL (`SELECT ... FROM global_temp.bot_share`). It refreshes every 10 seconds.

## 5. Configuration (the "stream length" settings)

Everything is in `.env`. After a change run `docker compose up -d` again.

| Setting | Default | Meaning |
|---------|---------|---------|
| `GITHUB_POLL_PERIOD` | `120 sec` | How often NiFi calls GitHub |
| `GITHUB_TOKEN` | empty | Optional free token = more requests per hour |
| `EVENT_ALLOWLIST` | 8 types | Our own filter rule |
| `STAR_WINDOW_MIN` / `STAR_SLIDE_MIN` | 10 / 1 | Sliding window length / step |
| `BOT_WINDOW_MIN` | 1 | Window of the bot share |
| `MIX_WINDOW_MIN` | 5 | Window of the event types |
| `WATERMARK_MIN` | 10 | Allowed lateness |
| `TRIGGER_INTERVAL` | `10 seconds` | Spark micro-batch interval |
| `STARTING_OFFSETS` | `earliest` | `earliest` = replay the topic, `latest` = new data only |
| `BACKPRESSURE_OBJECTS` | 10000 | NiFi queue limit (use 5 for the back-pressure test) |
| `LIVE_SOURCE` | `on` | `off` = only read saved files (fallback / exact-count tests) |

Changing NiFi settings needs a rebuilt flow: `docker compose down -v` then `docker compose up -d --build`.

## 6. Handing in (checklist)

| Deliverable | Where |
|-------------|-------|
| NiFi flow definition | `nifi/flow-export/github_star_rush_flow.json` |
| Screenshots of the NiFi canvas + controller services | NiFi UI (Cache Server / Cache Client are in the process group settings) |
| Kafka topic names + create commands | `kafka/create_topics.sh`, `kafka/README.md` |
| Spark script, spark-submit command with `--packages` | `spark/app/`, `docker-compose.yml` (service `spark`) |
| Console recording / screenshots | `data/output/spark_console.log` + `docker compose logs -f spark` |
| Test evidence (one per test) | `docs/TESTING.md` |
| Dashboard screenshots | Superset |

## 7. Data protection

- User names (`login`) are used **only inside NiFi** to decide "bot or not", then thrown away.
  They are **never** published to Kafka, printed by Spark or shown in Superset.
- Only aggregates are shown (counts, shares, repository names).
- NiFi sends a descriptive `User-Agent` and polls slowly to respect GitHub's rate limit.

## 8. Troubleshooting

| Problem | Solution |
|---------|----------|
| Dashboard charts are empty | Wait 2-3 minutes. Check `docker compose logs spark` for the tables. |
| `superset-setup` keeps waiting | Spark is still starting or downloading packages: `docker compose logs spark` |
| GitHub error 403 in NiFi (red bulletin on the InvokeHTTP processor) | Rate limit. Wait, increase `GITHUB_POLL_PERIOD`, or use `GITHUB_TOKEN`, or use the fallback. |
| NiFi page does not open | It needs about 2 minutes. `docker compose logs nifi` |
| A NiFi processor shows a yellow/red warning | Read the `nifi-deployer` log (`docker compose logs nifi-deployer`) - it prints validation problems. |
| `Permission denied` on data folders | `chmod -R 777 data checkpoints nifi/flow-export` |
| After a Spark restart the dashboard is empty for a moment | Normal. The views are filled again after the first micro-batch (10 s). |
| Everything is broken | `sh scripts/reset.sh` and start again |
