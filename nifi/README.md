# Apache NiFi - the data collector and filter

NiFi is the **first stage** of the pipeline. It reads the public GitHub events, cleans and filters them, and sends the result to Kafka.

```
GitHub API ──► NiFi ──► Kafka ──► Spark ──► Superset
              (you are here)
```

## What NiFi does in this project

1. **Collects** the newest public events from `https://api.github.com/events` (100 events per request, one request every 2 minutes by default).
2. **Saves a copy** of every raw response in `data/recorded/` so you can replay the same data later.
3. **Splits** the JSON array into one record per event.
4. **Extracts** only the fields we need: event id, event type, repository name, actor login, time.
5. **Removes duplicates** (two requests overlap, so the same event can arrive twice).
6. **Flags** every event: `is_bot` (the account name ends with `[bot]`) and `is_star` (the event type is `WatchEvent`).
7. **Filters** by event type (allow-list). Allowed types: `WatchEvent, PushEvent, PullRequestEvent, IssuesEvent, IssueCommentEvent, ForkEvent, CreateEvent, PullRequestReviewEvent`.
8. **Publishes** to Kafka:
   - kept events -> topic `github-stars`
   - dropped events -> topic `github-dropped` (only counts and a reason, never details)

**Privacy:** the user name is used only to decide bot / human. It is **never** sent to Kafka.

## Message formats

Kept event (`github-stars`):
```json
{"event_id":"123","event_type":"PushEvent","repo":"owner/name","is_bot":false,"is_star":false,"created_at":"2026-12-06T10:15:30Z"}
```

Dropped event (`github-dropped`):
```json
{"event_id":"456","event_type":"MemberEvent","reason":"not_relevant","created_at":"2026-12-06T10:15:31Z"}
```
`reason` is `duplicate` (already seen) or `not_relevant` (type not in the allow-list).

## The flow: 15 processors + 2 controller services

Everything is inside the process group **GitHub Star Rush**. On the NiFi canvas you first see only this one box. **Double-click it** to see the processors.

| # | Processor | Job |
|---|---|---|
| 1 | Poll GitHub events (live) | `InvokeHTTP` - gets events from GitHub |
| 1b | Read saved file (fallback) | `GetFile` - reads JSON files from `data/input` |
| 1c | Name raw file | `UpdateAttribute` - gives the copy a time-based file name |
| 1d | Save raw response | `PutFile` - writes the copy to `data/recorded` |
| 2 | Split events | `SplitJson` - one FlowFile per event |
| 3 | Extract fields | `EvaluateJsonPath` - reads the fields into attributes |
| 4 | Skip duplicate events | `DetectDuplicate` - uses the cache service |
| 5 | Flag bot and star | `UpdateAttribute` - adds `is_bot`, `is_star` |
| 5b | Reason = duplicate | `UpdateAttribute` |
| 6 | Filter events | `RouteOnAttribute` - the allow-list filter |
| 6b | Reason = not_relevant | `UpdateAttribute` |
| 7 | Build kept JSON | `ReplaceText` |
| 7b | Build dropped JSON | `ReplaceText` |
| 8 | Publish to Kafka (kept) | `PublishKafka` |
| 8b | Publish to Kafka (dropped) | `PublishKafka` |

Controller services: **Cache Server** and **Cache Client** (the memory used to remember event ids for 1 hour).

## Files in this folder

| File / folder | Purpose |
|---|---|
| `deploy_flow.py` | Builds the whole flow automatically through the NiFi REST API. No clicking needed. |
| `flow-export/github_star_rush_flow.json` | A saved copy of the flow definition (created after the first start). |
| `Dockerfile` (if present) | Image of the `nifi-deployer` helper container. |

The flow is built **once**, by the container `nifi-deployer`. NiFi keeps it in a Docker volume. If the flow already exists, the deployer does nothing.

## Settings (`.env`)

| Variable | Default | Meaning |
|---|---|---|
| `GITHUB_POLL_PERIOD` | `120 sec` | How often NiFi asks GitHub for events |
| `GITHUB_PER_PAGE` | `100` | Events per request (max 100) |
| `GITHUB_TOKEN` | empty | Optional token = more requests per hour. Use with `GITHUB_POLL_PERIOD=20 sec` for more data |
| `LIVE_SOURCE` | `on` | `off` = disable GitHub and use only files from `data/input` |
| `SAVE_RAW_RESPONSES` | `on` | `on` = keep a copy of every response in `data/recorded` |
| `EVENT_ALLOWLIST` | see above | Comma-separated event types that are kept |

## Folders

| Folder | Use |
|---|---|
| `data/recorded/` | Raw GitHub responses saved by NiFi (output) |
| `data/input/` | Files NiFi reads as a fallback (input). NiFi **deletes** each file after reading it |

Replay saved data:
```bash
cp data/recorded/*.json data/input/
```

## Open NiFi

- URL: http://localhost:8080/nifi
- Check the processors: open the group, press `Ctrl+Shift+F` (fit to screen). Counters on each processor show the flow of data.

## Common problems

| Problem | Reason / fix |
|---|---|
| I see only one box on the canvas | It is the process group. Double-click it. |
| The page does not open for 3-5 minutes after start | NiFi is slow to start. Wait. |
| `data/input` is empty | Normal. With `LIVE_SOURCE=on` NiFi reads GitHub directly. |
| I changed `deploy_flow.py` but nothing changed | The flow is built once. Rebuild: `docker compose down -v` then `docker compose up -d --build` |
| Very few stars | GitHub's public feed is a small sample; only ~2 of 100 events are stars. |
