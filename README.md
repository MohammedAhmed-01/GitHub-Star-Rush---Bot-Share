<div align="center">

<img src="assets/banner.gif" alt="GitHub Star Rush & Bot Share: NiFi, Kafka, Spark and Superset running inside Docker Compose, fed by the GitHub API" width="100%"/>

<br/>

[![Apache NiFi](https://img.shields.io/badge/Apache%20NiFi-1.28.1-728E9B?style=for-the-badge&logo=apachenifi&logoColor=white)](https://nifi.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.4.0%20KRaft-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Spark-4.1.2%20Structured%20Streaming-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Superset](https://img.shields.io/badge/Apache%20Superset-6.1.0-20A6C9?style=for-the-badge&logo=apachesuperset&logoColor=white)](https://superset.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![Python](https://img.shields.io/badge/PySpark-Python%203-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)

**A fully containerised real-time data pipeline that finds the GitHub repositories collecting stars fastest<br/>and measures how much public activity comes from bot accounts. No database is used.**

</div>

<br/>

| | | |
|:--|:--|:--|
| [01 Overview](#overview) | [02 Architecture](#architecture) | [03 Quick Start](#quick-start) |
| [04 Pipeline Stages](#pipeline-stages) | [05 Configuration & Tools](#configuration) | [06 Testing](#testing) |
| [07 Deliverables](#deliverables) | [08 Data Protection](#data-protection) | [09 Troubleshooting](#troubleshooting) |

<br/>

<a id="overview"></a>
<img src="assets/headers/01-overview.gif" alt="01 Overview" width="100%"/>

This is **Project 9, "GitHub Star Rush and Bot Share"**, from the *Real-Time Data Pipeline Projects* brief of the Selected Topics course. The pipeline collects live public data (or replays saved files), filters it in NiFi, publishes it to Kafka, processes it with Spark Structured Streaming, and shows the result in two places: readable tables in the **console** (the primary output) and an **Apache Superset** dashboard. Every service runs inside **Docker Compose**, started with one command.

**Spark keeps its result tables in memory** (global temp views) and Superset reads them directly through the Spark Thrift Server, so the whole project needs no database.

### At a glance

| | |
|:--|:--|
| **Question we answer** | Which repositories are getting stars quickly right now, and what share of all events comes from bot accounts? |
| **Data source** | GitHub public events API, `https://api.github.com/events` (no account or key needed), or saved JSON files |
| **Core logic** | Split `WatchEvent` (a star) from other events, flag actors whose login ends with `[bot]`, count stars per repository in a sliding window, and compute the bot share of all kept events |
| **Kafka topics** | `github-stars` (kept events) and `github-dropped` (what NiFi filtered out) |
| **Outputs** | Console report, CSV snapshots in `data/output/`, and a live Superset dashboard |
| **Runtime** | Docker Compose, one container per service, no database |

### Two questions the pipeline answers

1. **Star rush:** which repositories receive the most stars (`WatchEvent`) in a sliding time window?
2. **Bot share:** what percentage of all kept events comes from accounts whose name ends with `[bot]`?

### Tech stack

| Layer | Tool | Version or note |
|:--|:--|:--|
| Source | GitHub Events API | Unauthenticated limit: 60 requests per hour |
| Ingest and filter | Apache NiFi | 1.28.1, standard processors only |
| Message backbone | Apache Kafka | 4.4.0, KRaft mode, one broker, no ZooKeeper |
| Processing | Apache Spark (PySpark) | 4.1.2 Structured Streaming, Scala 2.13, Java 21, `local[*]` mode |
| Kafka connector | `spark-sql-kafka-0-10` | `_2.13:4.1.2`, must match your Spark and Scala versions |
| SQL access | Spark Thrift Server | Started inside the Spark job, port 10000 |
| Dashboard | Apache Superset | 6.1.0 with the PyHive driver |
| Runtime | Docker Compose | On Windows, use WSL2 |
| Database | None | Spark global temp views only |

<br/>

<a id="architecture"></a>
<img src="assets/headers/02-architecture.gif" alt="02 Architecture" width="100%"/>

<div align="center">
<img src="assets/pipeline.gif" alt="Animated pipeline: GitHub, NiFi, Kafka, Spark, then Console and Superset, all inside Docker Compose" width="100%"/>
</div>

<br/>

| # | Stage | Tool | What happens |
|:-:|:--|:--|:--|
| 1 | **Poll** | GitHub Events API | Public events are polled every 2 minutes (or read from saved files). |
| 2 | **Ingest and filter** | Apache NiFi | Events are split, de-duplicated, fields are extracted, `WatchEvent` is separated from other events, and bot actors are flagged. |
| 3 | **Publish** | Apache Kafka | Kept events go to `github-stars`, dropped ones (id, type, reason) to `github-dropped`. |
| 4 | **Process** | Spark Structured Streaming | Reads both topics, parses the JSON with explicit schemas, and runs windowed aggregations. |
| 5 | **Deliver** | Console, CSV, Thrift Server, Superset | Readable console tables, CSV snapshots, and a live dashboard that runs SQL on Spark views. |

```mermaid
flowchart LR
    A[GitHub events API<br/>or saved JSON file] --> B
    subgraph DOCKER [Docker Compose]
      B[NiFi<br/>split, dedupe, flag, filter] -->|kept: JSON per event| C[(Kafka topic<br/>github-stars)]
      B -->|dropped: id, type, reason| D[(Kafka topic<br/>github-dropped)]
      C --> E[Spark Structured Streaming<br/>PySpark, local mode]
      D --> E
      E --> F[Console report<br/>+ CSV in data/output]
      E --> G[global_temp views<br/>in Spark memory]
      G --> H[Spark Thrift Server :10000]
      H --> I[Superset dashboard :8088]
    end
```

### Startup order (all automatic)

1. **Kafka** starts; `kafka-init` creates the two topics.
2. **NiFi** starts (about 2-5 min); `nifi-deployer` builds and starts the whole flow through the REST API.
3. **Spark** starts, downloads the Kafka package, starts the Thrift Server and the 6 streaming queries.
4. **Superset** starts; `superset-setup` waits for Spark, then builds the datasets, charts and dashboard.

### Docker services

| Service | Image | Role |
|:--|:--|:--|
| `kafka` | `apache/kafka` | Broker (KRaft) |
| `kafka-init` | `apache/kafka` | Creates topics once, then exits |
| `kafka-ui` | `kafbat/kafka-ui` | Web UI to inspect topics and messages |
| `nifi` | `apache/nifi` | Ingest and filter engine |
| `nifi-deployer` | `python:3.14-slim` | Builds the NiFi flow once, then exits |
| `spark` | `apache/spark:...-java21-python3-ubuntu` | Streaming job + Thrift Server |
| `superset` | built from `superset/Dockerfile` | Dashboard web server |
| `superset-setup` | same Superset image | Builds the dashboard once, then exits |

### Design decisions

| Decision | Why |
|:--|:--|
| Filter in NiFi, before Kafka | Kafka only carries the records the pipeline needs. |
| Two Kafka topics | `github-stars` carries only needed records; `github-dropped` carries tiny records only to count what was dropped. |
| One kept topic for stars and bots | Bot share needs all kept events, star rush needs only stars, so one topic plus an `is_star` field serves both. |
| Login not published | Ethics: only an `is_bot` flag leaves NiFi, never the actor handle. |
| Explicit schema with `from_json` | No schema guessing, and bad records are easy to spot. |
| Windowed aggregation with a watermark | Results update as events arrive and old windows close. |
| `checkpointLocation` on every query | Makes the restart test meaningful: each query resumes from stored offsets. |
| `complete` mode + `foreachBatch` | Small tables; Superset needs the full table; one place to print and publish. |
| Global temp views + Thrift Server inside the job | Superset reads Spark directly with no database; views are visible to all Thrift sessions of the same application. |
| Superset virtual datasets | A dataset is just SQL on a Spark view, so there is no metadata sync. |
| `NOSASL` and plain HTTP NiFi | Simplest local setup, no certificates or passwords (local use only). |
| 60-minute star window | The public feed holds very few stars per minute. |
| Allow-list of 8 event types | Keeps the bot share comparable and Kafka smaller; configurable via `EVENT_ALLOWLIST`. |

### Spark windows

| Result | Window | Why |
|:--|:--|:--|
| Stars per repo | sliding 60 min, step 1 min | Meaningful leaderboard, refreshed every minute |
| Bot share | tumbling 1 min | Smooth time chart |
| Event types | tumbling 5 min | Fewer, bigger buckets |
| Dropped | tumbling 1 min | Same x-axis as bot share, so kept vs dropped lines up |

<br/>

<a id="quick-start"></a>
<img src="assets/headers/03-quick-start.gif" alt="03 Quick Start" width="100%"/>

**Requirements:** Docker Desktop (Windows: with WSL2) or Docker Engine with `docker compose`, about 6-8 GB free RAM, and internet access (for live GitHub data and the first-time image downloads).

### Option 1: one command (recommended)

```bash
bash start_all.sh
```

It checks Docker, prepares folders, cleans the old run, builds and starts everything, waits for NiFi, Spark and Superset, and follows the Spark report.

| Flag | Meaning |
|:--|:--|
| `--keep` | Start again and keep the old data |
| `--no-logs` | Do not follow the Spark console at the end |

### Option 2: step by step

```bash
# 1) Prepare folders (Linux / macOS / WSL2)
mkdir -p data/input data/recorded data/output checkpoints nifi/flow-export
chmod -R 777 data checkpoints nifi/flow-export

# 2) Clean the old run (deletes Kafka, NiFi, Spark state)
docker compose down -v
rm -rf checkpoints/*

# 3) Build and start everything (first start: 5-10 minutes of downloads)
docker compose up -d --build

# 4) Watch the Spark console (first report after about 20 s)
docker compose logs -f --tail=0 spark
```

### Verify

```bash
docker compose ps                               # services are Up
docker compose logs nifi-deployer | tail -5     # ends with: Done. Open NiFi
docker compose logs superset-setup | tail -5    # ends with: DONE. Open your dashboard
ls data/recorded                                # raw GitHub files appear (every 2 min)
```

Data appears after the first GitHub poll (up to 2 minutes) plus the first Spark micro-batch (10 seconds).

Stop: `docker compose down` | Clean restart: `sh scripts/reset.sh`

### Service URLs and ports

| Tool | URL / address | Login | What you see |
|:--|:--|:--|:--|
| **Superset dashboard** | http://localhost:8088/superset/dashboard/github-star-rush/ | `admin` / `admin` | Live dashboard |
| **NiFi** | http://localhost:8080/nifi | none | Flow canvas |
| **Kafka UI** | http://localhost:8081 | none | Topics and messages |
| **Spark UI** | http://localhost:4040 | none | Streaming queries |
| **Spark Thrift Server** | `localhost:10000` | none | SQL (DBeaver, beeline, Superset) |
| **Kafka broker** | `localhost:9092` (inside Docker: `kafka:29092`) | none | Console consumer / own clients |

### Repository layout

<details>
<summary><b>Show the full project tree</b></summary>

```text
github-star-rush/
│
├── docker-compose.yml          All services, volumes and start order (one command)
├── .env                        Every setting: versions, topics, windows, poll rate, filter list
├── .gitignore                  Ignores generated data, checkpoints, caches
├── .vscode/
│   └── settings.json           Editor: python.terminal.useEnvFile = true
│
├── README.md                   This file (full project documentation)
├── README_RUN.md               Short "how to run" cheat sheet (commands only)
├── start_all.sh                One-command clean start + health checks + Spark log follow
│
├── assets/                     README banner, pipeline animation and section header GIFs
│
├── nifi/                       STAGE 1 - INGEST + FILTER
│   ├── README.md               NiFi documentation
│   ├── deploy_flow.py          Builds the flow via the NiFi REST API (15 processors, 2 services)
│   └── flow-export/
│       ├── .gitkeep
│       └── github_star_rush_flow.json   Exported flow definition (deliverable)
│
├── kafka/                      STAGE 2 - TRANSPORT
│   ├── README.md               Kafka documentation and useful commands
│   └── create_topics.sh        Creates github-stars (3 partitions) and github-dropped (1 partition)
│
├── spark/                      STAGE 3 - PROCESS
│   ├── README.md               Spark documentation
│   ├── .ivy2/                  (generated) cache of the downloaded Kafka package
│   └── app/
│       ├── config.py           All settings, read from environment variables
│       ├── transforms.py       Schemas, JSON parsing, aggregations (pure logic, no I/O)
│       ├── stream_job.py       Main job: Kafka -> queries -> console report, views, CSV, Thrift Server
│       └── log4j2.properties   Silences Spark/Kafka log noise
│
├── superset/                   STAGE 4 - DASHBOARD
│   ├── README.md               Superset documentation
│   ├── Dockerfile              Superset + PyHive/thrift driver
│   ├── superset_config.py      Theme, colour palette, refresh intervals, HTML sanitisation
│   ├── entrypoint.sh           First-start setup, then starts gunicorn
│   └── create_dashboard.py     Builds datasets, 16 charts, layout, CSS and banner via REST API
│
├── data/
│   ├── README.md               Explains the three folders
│   ├── input/                  INPUT    JSON files that NiFi GetFile reads (then deletes)
│   ├── recorded/               RECORDED raw GitHub responses saved by NiFi / save_fallback.sh
│   └── output/                 OUTPUT   spark_console.log, top_repos.csv, top_repos_all.csv,
│                                        hot_repos.csv, bot_share.csv
│
├── checkpoints/                CHECKPOINT - Spark query progress (restart test)
│
├── tests/
│   ├── test_transforms.py      Spark logic test without Kafka (compares with expected counts)
│   ├── test_thrift_link.py     Proves SQL clients can read Spark views via the Thrift Server
│   └── fixtures/
│       └── sample_events.json  23 hand-made events with known expected results
│
├── scripts/
│   ├── check_kafka.sh          Shows messages and end offsets of a Kafka topic
│   ├── save_fallback.sh        Saves real GitHub responses into data/recorded/
│   ├── expected_counts.py      Re-implements the NiFi rules in plain Python
│   └── reset.sh                Wipes containers, volumes, checkpoints and output
│
└── docs/
    ├── ARCHITECTURE.md         Design decisions, filter rules, windows, limits
    └── TESTING.md              The 6 checklist tests + fallback procedure
```

</details>

| Folder | Role | Written by | Read by |
|:--|:--|:--|:--|
| `data/input/` | Replay / test input | You | NiFi `GetFile` (deletes after reading) |
| `data/recorded/` | Library of real raw responses | NiFi `PutFile`, `save_fallback.sh` | You (copy to `input/` to replay) |
| `data/output/` | Results and console log | Spark | You |
| `checkpoints/` | Spark progress | Spark | Spark (on restart) |
| `nifi/flow-export/` | Flow definition | `deploy_flow.py` | You (hand-in) |

<br/>

<a id="pipeline-stages"></a>
<img src="assets/headers/04-pipeline-stages.gif" alt="04 Pipeline Stages" width="100%"/>

### 1. Ingestion and filtering (NiFi)

NiFi collects the events, cleans and filters them, and publishes to Kafka. `nifi/deploy_flow.py` creates the whole flow automatically inside the process group **GitHub Star Rush** (double-click the single box on the canvas to open it).

1. **Collects** events from `https://api.github.com/events?per_page=100` every 2 minutes.
2. **Saves a raw copy** of every response in `data/recorded/` (replay library).
3. **Splits** the JSON array into one FlowFile per event.
4. **Extracts** the fields: event id, type, repo name, actor login, time.
5. **Removes duplicates** (consecutive polls overlap).
6. **Flags** each event: `is_bot` (login ends with `[bot]`) and `is_star` (type is `WatchEvent`).
7. **Filters** by an event-type allow-list and requires a repository name.
8. **Publishes** kept events to `github-stars` and dropped ones to `github-dropped`.

<details>
<summary><b>The flow: 15 processors and 2 controller services</b></summary>

| # | Processor | Type | Job |
|:-:|:--|:--|:--|
| 1 | Poll GitHub events (live) | `InvokeHTTP` | Calls the GitHub API |
| 1b | Read saved file (fallback) | `GetFile` | Reads `*.json` from `/data/input` |
| 1c | Name raw file | `UpdateAttribute` | Time-based file name for the copy |
| 1d | Save raw response | `PutFile` | Writes the copy to `/data/recorded` |
| 2 | Split events | `SplitJson` | `$[*]`, one FlowFile per event |
| 3 | Extract fields | `EvaluateJsonPath` | Reads fields into attributes |
| 4 | Skip duplicate events | `DetectDuplicate` | Uses the cache service (1 hour) |
| 5 | Flag bot and star | `UpdateAttribute` | Adds `is_bot`, `is_star` |
| 5b | Reason = duplicate | `UpdateAttribute` | `drop_reason=duplicate` |
| 6 | Filter events | `RouteOnAttribute` | Routes `star`, `activity`, `unmatched` |
| 6b | Reason = not_relevant | `UpdateAttribute` | `drop_reason=not_relevant` |
| 7 | Build kept JSON | `ReplaceText` | Builds the kept message (no user name) |
| 7b | Build dropped JSON | `ReplaceText` | Builds the dropped message |
| 8 | Publish to Kafka (kept) | `PublishKafka_2_6` | Topic `github-stars` |
| 8b | Publish to Kafka (dropped) | `PublishKafka_2_6` | Topic `github-dropped` |

**Controller services:** `Cache Server` (`DistributedMapCacheServer`, port 4557, 100,000 entries) and `Cache Client` (used by `DetectDuplicate`).

```text
InvokeHTTP --+--> UpdateAttribute (file name) --> PutFile            => data/recorded/*.json
             |
             +--> SplitJson --> EvaluateJsonPath --> DetectDuplicate
GetFile -----+                                         |            |
                                              non-duplicate     duplicate
                                                    |               |
                                          UpdateAttribute     UpdateAttribute
                                          (is_bot, is_star)   (reason=duplicate)
                                                    |               |
                                           RouteOnAttribute         |
                                     star / activity | unmatched    |
                                          |          +--> UpdateAttribute (reason=not_relevant)
                                  ReplaceText (kept JSON)           |
                                          |                  ReplaceText (dropped JSON)
                                PublishKafka github-stars           |
                                                           PublishKafka github-dropped
```

</details>

**Filter rules**

| Rule | Description |
|:--|:--|
| Duplicates dropped | `DetectDuplicate` on `event_id`, age-off 1 hour |
| Stars separated | `star` route = `WatchEvent` with a repo name |
| **Our own rule (allow-list)** | Only 8 developer-activity types and a non-empty repo name are kept: `WatchEvent, PushEvent, PullRequestEvent, IssuesEvent, IssueCommentEvent, ForkEvent, CreateEvent, PullRequestReviewEvent` |
| Bot detection | Login ends with `[bot]` |

**Message formats**

Kept (`github-stars`):

```json
{"event_id":"123","event_type":"PushEvent","repo":"owner/name","is_bot":false,"is_star":false,"created_at":"2026-12-06T10:15:30Z"}
```

Dropped (`github-dropped`), where `reason` is `duplicate` or `not_relevant`:

```json
{"event_id":"456","event_type":"MemberEvent","reason":"not_relevant","created_at":"2026-12-06T10:15:31Z"}
```

**Notes**

- The flow is built **once**. NiFi keeps it in a Docker volume. To rebuild: `docker compose down -v` then `docker compose up -d --build`.
- With `LIVE_SOURCE=off` the live processor is **DISABLED** and only `GetFile` feeds the flow.
- An optional `GITHUB_TOKEN` is sent as `Authorization: Bearer ...` for a higher rate limit.
- NiFi needs 2-5 minutes to start; the page may not open before that.

### 2. Publishing (Kafka)

Kafka buffers messages between NiFi and Spark. If Spark stops, nothing is lost: it continues from its last offset on restart, and can replay everything with `STARTING_OFFSETS=earliest`.

| Topic | Partitions | Written by | Read by | Content |
|:--|:-:|:--|:--|:--|
| `github-stars` | 3 | NiFi (kept) | Spark | `event_id, event_type, repo, is_bot, is_star, created_at` |
| `github-dropped` | 1 | NiFi (dropped) | Spark | `event_id, event_type, reason, created_at` |

Topics are created by `kafka/create_topics.sh` **before** the NiFi flow runs. The message **key** is `event_id`. Auto topic creation is disabled.

| From | Address |
|:--|:--|
| Inside Docker (NiFi, Spark) | `kafka:29092` |
| Your computer | `localhost:9092` |

```bash
# list topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

# read messages
sh scripts/check_kafka.sh                    # github-stars, 10 messages
sh scripts/check_kafka.sh github-dropped 5   # dropped topic, 5 messages

# count messages (end offsets)
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka:29092 --topic github-stars
```

> After `docker compose down -v` (Kafka data deleted), also delete `checkpoints/` (`start_all.sh` does it). Otherwise Spark expects offsets that no longer exist.

### 3. Processing (Spark Structured Streaming)

One PySpark job (`spark/app/stream_job.py`) runs in `local[*]` mode inside the `spark` container.

- Reads both Kafka topics and parses the JSON with **explicit schemas** (never guessed).
- Computes the aggregations with windows and a watermark.
- Prints **one organised live report** every `REPORT_INTERVAL_SEC` seconds.
- Publishes every result as a **global temp view** (a table in memory) and saves CSV snapshots in `data/output/`.
- Starts the **Thrift Server** (port 10000) in the same job.
- Sets a `checkpointLocation` on each of the 6 queries, so a restarted query resumes from stored offsets.

| File | Purpose |
|:--|:--|
| `config.py` | Settings from environment variables with defaults |
| `transforms.py` | `KEPT_SCHEMA`, `DROPPED_SCHEMA`, `parse_kept`, `parse_dropped`, `star_counts`, `star_totals`, `repo_activity`, `bot_share`, `event_mix`, `dropped_counts` |
| `stream_job.py` | Session, handlers per result, console report, views, CSV, Thrift Server, 6 streaming queries |
| `log4j2.properties` | Errors only; Kafka, Hive and Derby loggers off |

**Event time and watermark:** event time is the GitHub `created_at` (fallback: Kafka timestamp). The watermark is `WATERMARK_MIN` (10 minutes). Output mode is `complete` (small tables, Superset needs the full table); `foreachBatch` prints a table and refreshes the view.

**Result tables (views)**

| View | Content | Window |
|:--|:--|:--|
| `star_rush` | Stars per repo | Sliding: 60 min, step 1 min |
| `top_repos` | Top 10 of the latest window | from `star_rush` |
| `top_repos_all` | Top 10 stars since job start | none |
| `hot_repos` | Top 10 most active repos, bot/human split | none |
| `repo_count` | Number of different repos seen | none |
| `bot_share` | Total, bot, human events and bot % | Tumbling: 1 min |
| `event_mix` | Events per type, bot/human | Tumbling: 5 min |
| `dropped_events` | Records dropped per reason | Tumbling: 1 min |

Read any of them with `SELECT * FROM global_temp.<name>`. Empty versions of all views are created at start so Superset never fails on a missing table.

**The 6 streaming queries:** `star_rush`, `star_totals`, `repo_activity`, `bot_share`, `event_mix`, `dropped_events`, each with its own checkpoint folder under `checkpoints/`.

**Console report (fixed order):** `OVERVIEW` -> `1/6 STAR RUSH` -> `2/6 STAR LEADERBOARD` -> `3/6 HOT REPOSITORIES` -> `4/6 BOT SHARE PER MINUTE` -> `5/6 EVENT TYPES` -> `6/6 DATA QUALITY`

```bash
docker compose logs -f --tail=0 spark      # live
cat data/output/spark_console.log          # saved copy
```

**`spark-submit` used by Compose**

```bash
/opt/spark/bin/spark-submit --master "local[*]" \
  --driver-java-options "-Dlog4j2.configurationFile=file:/opt/app/log4j2.properties" \
  --conf spark.jars.ivy=/tmp/ivy --conf spark.ui.showConsoleProgress=false \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2 \
  /opt/app/stream_job.py
```

**Output files** (`data/output/`): `top_repos.csv`, `top_repos_all.csv`, `hot_repos.csv`, `bot_share.csv`, `spark_console.log`

> **Why "Top by stars" may show few repos:** GitHub's public feed is a small sample, only about 2 of 100 events are stars. That is why the default star window is **60 minutes** and why the all-time leaderboard and the "hot repos" table exist.

### 4. Output (Console and Superset)

- **Console:** the readable report above, also saved to `data/output/spark_console.log`.
- **Superset:** connects to Spark with `hive://superset@spark:10000/default?auth=NOSASL` and runs SQL on `global_temp.*`. `create_dashboard.py` (container `superset-setup`) builds everything and can be re-run safely: it deletes the old charts, datasets and dashboard first.

**Dashboard: "GitHub Star Rush & Bot Share - Live"**: 10 datasets, 16 charts, 5 sections, auto-refresh every **10 seconds**.

| Section | Charts |
|:--|:--|
| Banner | HTML pipeline banner (GitHub API -> NiFi -> Kafka -> Spark -> Thrift -> Superset) |
| **Key metrics** (6 cards) | Records kept, Records dropped, Stars seen, Active repositories, Bot events, Bot share % |
| **Live trends** | Bot share per minute (area line), Bots vs humans per minute (stacked bars) |
| **Star rush** | Top repos (last 60 min), Star leaderboard (all time) |
| **Repository activity** | Hot repos - bots vs humans, Hot repos - activity table |
| **Event mix and data quality** | Event types (donut), Bots vs humans by event type, Why NiFi dropped records (donut), Kept vs dropped records |

**Datasets** (virtual, one SQL query each): `gsr_kpis`, `gsr_bot_share`, `gsr_actor_mix`, `gsr_top_repos`, `gsr_top_alltime`, `gsr_hot_repos`, `gsr_hot_actor`, `gsr_event_types`, `gsr_kept_dropped`, `gsr_dropped_reason`

| File | Purpose |
|:--|:--|
| `Dockerfile` | Superset + `pyhive==0.7.0` + `thrift==0.16.0` (uses `uv` if present) |
| `superset_config.py` | Secret key, CSRF/Talisman off (local demo), refresh choices, palette `gsrColors`, theme tokens, HTML sanitisation extension for the banner |
| `entrypoint.sh` | `db upgrade`, create admin, `init`, then gunicorn on port 8088 |
| `create_dashboard.py` | Waits for Superset and Spark, logs in, cleans, connects DB, creates datasets, charts, layout, CSS |

SQL Lab: menu **SQL -> SQL Lab**, database `Spark - GitHub stream`, e.g. `SELECT * FROM global_temp.hot_repos`.

To change the design, edit `superset_config.py`, then run `docker compose up -d --build superset` and `docker compose run --rm superset-setup`. Hard refresh the browser (`Ctrl+Shift+R`).

### 5. Fallback demo (no internet or API limits)

The fallback keeps the demo working without internet or if the API changes. Only the live call is replaced; split, filter, Kafka, Spark and Superset stay the same.

```bash
sh scripts/save_fallback.sh 3          # save 3 REAL responses (2 min apart)

# Later, without internet:
sed -i 's/^LIVE_SOURCE=.*/LIVE_SOURCE=off/' .env
docker compose down -v && docker compose up -d --build
cp data/recorded/*.json data/input/    # NiFi GetFile reads and removes them
```

Compare with the expected numbers: `python3 scripts/expected_counts.py data/recorded/<file>.json`

<br/>

<a id="configuration"></a>
<img src="assets/headers/05-configuration.gif" alt="05 Configuration and Tools" width="100%"/>

### Configuration reference (`.env`)

After a change run `docker compose up -d`. **NiFi settings need a rebuilt flow:** `docker compose down -v` then `docker compose up -d --build`.

**Versions**

| Variable | Default |
|:--|:--|
| `SPARK_VERSION` | `4.1.2` |
| `SCALA_VERSION` | `2.13` |
| `KAFKA_VERSION` | `4.4.0` |
| `NIFI_VERSION` | `1.28.1` |
| `SUPERSET_VERSION` | `6.1.0` |

**Kafka and NiFi**

| Variable | Default | Meaning |
|:--|:--|:--|
| `KAFKA_TOPIC` | `github-stars` | Kept topic |
| `KAFKA_DROPPED_TOPIC` | `github-dropped` | Dropped topic |
| `GITHUB_POLL_PERIOD` | `120 sec` | How often NiFi calls GitHub |
| `GITHUB_PER_PAGE` | `100` | Events per request (max 100) |
| `GITHUB_TOKEN` | empty | Optional token (use with e.g. `20 sec`) |
| `LIVE_SOURCE` | `on` | `off` = only read saved files |
| `SAVE_RAW_RESPONSES` | `on` | Keep a copy of each response in `data/recorded` |
| `EVENT_ALLOWLIST` | 8 types | Own filter rule |
| `BACKPRESSURE_OBJECTS` | `10000` | NiFi queue limit (use `5` for the back-pressure test) |

**Spark**

| Variable | Default | Meaning |
|:--|:--|:--|
| `STARTING_OFFSETS` | `earliest` | `earliest` = replay, `latest` = new data only |
| `TRIGGER_INTERVAL` | `10 seconds` | Micro-batch interval |
| `STAR_WINDOW_MIN` | `60` | Sliding window length |
| `STAR_SLIDE_MIN` | `1` | Sliding window step |
| `BOT_WINDOW_MIN` | `1` | Bot-share window |
| `MIX_WINDOW_MIN` | `5` | Event-type window |
| `WATERMARK_MIN` | `10` | Allowed lateness |
| `REPORT_INTERVAL_SEC` | `20` | Console report interval (default in `config.py`) |
| `THRIFT_PORT` | `10000` | Thrift Server port (default in `config.py`) |

**Superset**

| Variable | Default |
|:--|:--|
| `SUPERSET_ADMIN_USER` | `admin` |
| `SUPERSET_ADMIN_PASSWORD` | `admin` |
| `SUPERSET_SECRET_KEY` | placeholder, **change outside a demo** |

### Helper scripts

| Script | Use |
|:--|:--|
| `start_all.sh` | Clean start with checks (`--keep`, `--no-logs`) |
| `scripts/reset.sh` | `docker compose down -v` + delete checkpoints and output (via an alpine container, handles root-owned files) |
| `scripts/check_kafka.sh [topic] [n]` | Print n messages and end offsets of a topic |
| `scripts/save_fallback.sh [count]` | Save real GitHub responses to `data/recorded/` (2 min apart) |
| `scripts/expected_counts.py <file>` | Print the numbers NiFi should produce for a saved file |

### Common commands

```bash
docker compose down                       # stop (keeps data)
docker compose up -d                      # start again
docker compose ps                         # status
docker compose logs -f --tail=0 spark     # Spark console
docker compose logs -f nifi-deployer      # NiFi flow builder
docker compose logs --tail=50 <service>   # kafka, nifi, spark, superset, nifi-deployer, superset-setup
cp data/recorded/*.json data/input/       # replay saved data
```

| What you changed | Command |
|:--|:--|
| Spark code or `.env` | `docker compose up -d spark` |
| `superset_config.py` | `docker compose up -d --build superset`, then `docker compose run --rm superset-setup` |
| `create_dashboard.py` | `docker compose run --rm superset-setup` |
| `deploy_flow.py` / NiFi settings | `docker compose down -v` then `docker compose up -d --build` |

<br/>

<a id="testing"></a>
<img src="assets/headers/06-testing.gif" alt="06 Testing" width="100%"/>

Six tests from the checklist (details and screenshot guidance in `docs/TESTING.md`).

### Known fixture: `tests/fixtures/sample_events.json`

| Records read | Kept | Dropped | Duplicates | Not relevant | Stars | Bot events | Bot share |
|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| 23 | 18 | 5 | 2 | 3 | 8 | 3 | 16.7 % |

### Preparation (exact-count tests)

```bash
sh scripts/reset.sh
sed -i 's/^LIVE_SOURCE=.*/LIVE_SOURCE=off/' .env     # Windows: edit .env by hand
docker compose up -d --build
docker compose logs nifi-deployer                    # wait for "LIVE_SOURCE=off ..."
cp tests/fixtures/sample_events.json data/input/
```

### The six tests

Procedures and screenshot guidance for each test are in `docs/TESTING.md`.

| # | Test | What it proves | What to check |
|:-:|:--|:--|:--|
| 1 | **Source** | The first processor shows data. | NiFi `1. Poll GitHub events` / `1b. Read saved file` output and provenance; `2. Split events` emits 23 FlowFiles |
| 2 | **Filter** | A known sample is routed correctly. | `6. Filter events`: `star`=8, `activity`=10, `unmatched`=3; `4. Skip duplicate events`: `duplicate`=2 |
| 3 | **Kafka** | The consumer shows exactly what NiFi published. | `check_kafka.sh github-stars 18` and `github-dropped 5`; offsets add up to 18 / 5 |
| 4 | **End to end** | A saved response with a known record count gives the expected counts. | Spark console and dashboard show kept 18, dropped 5, stars 8, bots/humans 3/15, bot share 16.7 % |
| 5 | **Restart** | After restarting NiFi and Spark, the pipeline resumes. | `docker compose restart nifi spark`; Spark resumes from `checkpoints/`; NiFi's in-memory duplicate cache is lost (at-least-once delivery), so explain any duplicates |
| 6 | **Back-pressure** | NiFi stops upstream work instead of losing data. | Set threshold `5` on the connection before `8. Publish to Kafka (kept)`, stop that processor, feed data; connections turn red, upstream stops, nothing is lost |

### Automated unit-level tests

```bash
# Spark logic without Kafka (inside Docker)
docker compose exec spark /opt/spark/bin/spark-submit /opt/tests/test_transforms.py

# On your PC (Java 17 or 21)
pip install pyspark==4.1.2 && python3 tests/test_transforms.py

# Thrift link (Spark -> SQL client)
pip install pyspark==4.1.2 pyhive thrift && python3 tests/test_thrift_link.py
```

`test_transforms.py` applies the NiFi rules in Python (`expected_counts.py`), runs the same data through the Spark functions and prints `[OK]` / `[FAIL]` per check (kept, bots, stars, dropped, top repo).

<br/>

<a id="deliverables"></a>
<img src="assets/headers/07-deliverables.gif" alt="07 Deliverables" width="100%"/>

| Deliverable | Location |
|:--|:--|
| NiFi flow definition and screenshots of the running canvas, including the controller services | `nifi/flow-export/github_star_rush_flow.json`; NiFi UI (Cache Server / Cache Client in the group settings) |
| Kafka topic names and the commands used to create them | `kafka/create_topics.sh`, `kafka/README.md` |
| Spark script, the `spark-submit` command with `--packages`, and a recording or screenshots of the console output | `spark/app/`, `docker-compose.yml` (service `spark`), `data/output/spark_console.log` |
| Test evidence, one item for each test above | `docs/TESTING.md` procedures |
| Dashboard screenshots | Superset |
| Presentation | `docs/` |
| Completed Selected Topics cover sheet (team members and Team ID) | Hand-in |

<br/>

<a id="data-protection"></a>
<img src="assets/headers/08-data-protection.gif" alt="08 Data Protection and Ethics" width="100%"/>

- The user name (`actor.login`) is used **only inside NiFi** to compute `is_bot`, then discarded. It is **never** published to Kafka, printed by Spark or shown in Superset.
- Dropped records carry no repository and no user.
- The project shows **aggregates only**: counts, shares and repository names.
- Only public fields from the events API are used.
- NiFi sends a descriptive `User-Agent` and polls slowly to respect GitHub's terms and rate limit.

<br/>

<a id="troubleshooting"></a>
<img src="assets/headers/09-troubleshooting.gif" alt="09 Troubleshooting" width="100%"/>

| Problem | Solution |
|:--|:--|
| Dashboard charts are empty | Wait 2-3 minutes; check `docker compose logs spark` |
| `superset-setup` keeps waiting | Spark is still starting or downloading packages: `docker compose logs spark` |
| NiFi page does not open | It needs 2-5 minutes: `docker compose logs nifi` |
| GitHub 403 in NiFi (red bulletin on `InvokeHTTP`) | Rate limit: wait, raise `GITHUB_POLL_PERIOD`, set `GITHUB_TOKEN`, or use the fallback |
| NiFi processor shows yellow/red warning | Read `docker compose logs nifi-deployer` (prints validation problems) |
| I see only one box on the NiFi canvas | It is the process group: double-click it |
| `data/input` is empty | Normal with `LIVE_SOURCE=on` |
| `Permission denied` on data folders | `chmod -R 777 data checkpoints nifi/flow-export` |
| Port already in use (8080, 8088, 4040, 10000) | Stop the other program or change the port in `docker-compose.yml` |
| Spark fails after Kafka was reset | Delete `checkpoints/` (or use `start_all.sh`) |
| Banner shows as plain text | Check `HTML_SANITIZATION_SCHEMA_EXTENSIONS` in `superset_config.py`, restart Superset, rebuild the dashboard |
| Java stack traces in Spark console | Harmless Kafka shutdown messages; hidden by `log4j2.properties` and the `grep` filter |
| Dashboard empty briefly after Spark restart | Normal; views refill after the first micro-batch (10 s) |
| Spark cannot find the Kafka data source | The connector package is missing or does not match: pass `--packages` with the exact Spark and Scala versions |
| `DetectDuplicate` stays invalid | Enable `Cache Server` and `Cache Client` (port `4557`) and select the client in the processor |
| Duplicates appear after a restart | Expected (at-least-once). Explain it in the restart test evidence |
| Windowed results do not show up | Append mode only emits a window after the watermark closes it; this project uses `complete` mode |
| Everything is broken | `sh scripts/reset.sh`, then start again |

### Known limitations

- Without a token GitHub allows 60 requests/hour and 100 events per page, so the pipeline **samples** the stream.
- Bots without the `[bot]` suffix are not detected.
- `complete` mode keeps all windows in memory: fine for a demo; for days of data use `update` mode with a table store.
- Views live in Spark memory: empty after a Spark restart until the first micro-batch.
- NiFi's duplicate cache is in memory: after a NiFi restart some events can be published again (at-least-once).
- `NOSASL`, plain HTTP, `admin/admin` and disabled CSRF are **for local demos only**.

---

<sub>**Acknowledgements.** Built for the *Selected Topics* course. Logos belong to their respective projects and are used only to identify the tools: [GitHub](https://github.com/), [Apache NiFi](https://nifi.apache.org/), [Apache Kafka](https://kafka.apache.org/), [Apache Spark](https://spark.apache.org/), [Apache Superset](https://superset.apache.org/) and [Docker](https://www.docker.com/).</sub>

<br/>

<div align="center">

<sub>Real-time pipeline: GitHub Events API → NiFi → Kafka → Spark → Console and Superset, all in Docker.</sub>

</div>
