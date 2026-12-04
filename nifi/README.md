# NiFi - ingest and filter

**URL:** http://localhost:8080/nifi (plain HTTP, no login)  |  **Version:** 1.28.1  |  **Container:** `gsr-nifi`

NiFi reads GitHub events, filters them and publishes one JSON record per Kafka message.

## The flow (13 processors, built automatically by `deploy_flow.py`)

| # | Processor | What it does |
|---|-----------|--------------|
| 1 | `InvokeHTTP` | Calls `https://api.github.com/events?per_page=100` every 2 min (with `Accept` and `User-Agent` headers) |
| 1b | `GetFile` | **Fallback:** reads saved JSON files from `/data/input` (= `data/input/`) |
| 2 | `SplitJson` (`$[*]`) | One FlowFile per event |
| 3 | `EvaluateJsonPath` | Reads `id`, `type`, `repo.name`, `actor.login`, `created_at` into attributes |
| 4 | `DetectDuplicate` | Skips event ids already seen (polls overlap). Uses the cache services, age off 1 hour |
| 5 | `UpdateAttribute` | `is_bot = login endsWith [bot]`, `is_star = type == WatchEvent` |
| 6 | `RouteOnAttribute` | **The filter.** Routes: `star`, `activity`, else `unmatched` |
| 5b / 6b | `UpdateAttribute` | Adds `drop_reason` = `duplicate` or `not_relevant` |
| 7 | `ReplaceText` | Builds the kept JSON (no user name!) |
| 7b | `ReplaceText` | Builds the dropped JSON (id, type, reason, time) |
| 8 | `PublishKafka_2_6` | Kept -> topic `github-stars` |
| 8b | `PublishKafka_2_6` | Dropped -> topic `github-dropped` |

Controller services (needed by `DetectDuplicate`): `DistributedMapCacheServer` (port 4557) and
`DistributedMapCacheClientService` (localhost:4557). Open **Process Group settings -> Controller Services**
to take the screenshot.

## Filter rules

1. **Card rule:** `WatchEvent` (a star) is separated from the other events; accounts whose login ends with `[bot]` are flagged.
2. **Our own rule:** keep only 8 developer-activity types (`EVENT_ALLOWLIST` in `.env`) and require a repository name.
   Other types (wiki edits, member changes, releases ...) are dropped. Reason: see `docs/ARCHITECTURE.md`.

The RouteOnAttribute expressions:
```
star     = ${event_type:equals('WatchEvent'):and(${repo_name:isEmpty():not()})}
activity = ${event_type:equals('WatchEvent'):not():and(${event_type:in('PushEvent',...)}):and(${repo_name:isEmpty():not()})}```

## Message formats (published to Kafka)

```json
{"event_id":"1000","event_type":"WatchEvent","repo":"demo-org/rocket-ui","is_bot":false,"is_star":true,"created_at":"2026-12-03T10:00:05Z"}
{"event_id":"1003","event_type":"GollumEvent","reason":"not_relevant","created_at":"2026-12-03T10:01:01Z"}
```

## How many records are kept / dropped?

- In NiFi: the numbers on the connections (`In`, `Out`, queued) and **Data Provenance** (right click a processor).
- In Superset: the cards "Records kept" and "Records dropped" and the chart "Kept vs dropped records".
- With Kafka: `sh scripts/check_kafka.sh github-stars` and `... github-dropped` show the topic offsets.

## Useful actions

| Task | How |
|------|-----|
| See the flow definition file | `nifi/flow-export/github_star_rush_flow.json` (created at deploy) |
| Import the flow by hand | Drag a **Process Group** on the canvas -> **Upload** icon -> choose the JSON file |
| Re-export the flow | Right click the group -> **Download flow definition** |
| Stop live polling | Right click processor 1 -> **Stop** (or `LIVE_SOURCE=off` in `.env`) |
| Back-pressure test | Right click a connection -> **Configure** -> *Back Pressure Object Threshold* = 5 |
| Rebuild the flow from zero | `docker compose down -v` then `docker compose up -d --build` |

## Troubleshooting

- *403 from GitHub:* rate limit (60 requests/hour without token). Increase `GITHUB_POLL_PERIOD` or set `GITHUB_TOKEN`.
- *Processor invalid:* run `docker compose logs nifi-deployer`; it prints the validation errors.
- *GetFile does nothing:* files must end with `.json`; run `chmod -R 777 data`.
