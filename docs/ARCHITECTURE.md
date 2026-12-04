# Architecture and design decisions

## Pipeline

```mermaid
flowchart LR
    A[GitHub public events API<br/>or saved JSON file] --> B[NiFi<br/>split, dedupe, flag, filter]
    B -->|kept: JSON per event| C[(Kafka topic<br/>github-stars)]
    B -->|dropped: id, type, reason| D[(Kafka topic<br/>github-dropped)]
    C --> E[Spark Structured Streaming<br/>PySpark, local mode]
    D --> E
    E --> F[Console tables<br/>+ CSV in data/output]
    E --> G[global_temp views<br/>in Spark memory]
    G --> H[Spark Thrift Server :10000]
    H --> I[Superset dashboard :8088]
```

## Why these choices

| Decision | Reason |
|----------|--------|
| Two Kafka topics | `github-stars` carries only needed records (rule: "filter before publishing"). `github-dropped` carries tiny records without repo or user, only to *count* what was dropped. |
| Login is not published | Ethics rule: no handles. NiFi uses `actor.login` only to compute `is_bot`, then the value is not part of the JSON. |
| Stars and bots from the same topic | The bot share needs **all** kept events, the star rush needs only stars, so one topic and a field `is_star` is enough. |
| Spark `complete` mode + `foreachBatch` | Result tables are small, and Superset must read the full table. `foreachBatch` lets us print a nice console table and publish a view in one place. |
| Global temp views + Thrift Server inside the Spark job | This is how Superset can read directly from Spark without any database. Global temp views are visible to all Thrift sessions of the same Spark application. |
| `NOSASL` Thrift authentication | Simplest local setup and avoids compiling the SASL library in the Superset image. Only for local use. |
| Superset virtual datasets | A dataset is just a SQL query on a Spark view, so no table metadata has to be synchronised. |
| Plain HTTP NiFi | NiFi 1.x allows it, so there is no certificate or password step for students. Local use only. |

## Filter rules and why

1. **Duplicates are dropped** (`DetectDuplicate` on `event_id`, 1 hour). The GitHub events list changes slowly, so two polls return many of the same events. Without this, stars would be counted twice.
2. **Stars are separated from other events** (card rule): the star rush needs `WatchEvent` only, while the bot share uses all kept events.
3. **Our own rule - event-type allow-list + repository name required.** GitHub has about 15 event types. We keep the 8 that show real developer activity (`Watch, Push, PullRequest, Issues, IssueComment, Fork, Create, PullRequestReview`). Types such as `GollumEvent` (wiki), `MemberEvent`, `PublicEvent` or `ReleaseEvent` are rare, and would make the bot share depend on a few special events. Dropping them keeps the percentage comparable and Kafka smaller. The list is a setting (`EVENT_ALLOWLIST`), so the team can change it.
4. **Bot = login ends with `[bot]`** (card rule). Bots without this suffix are not detected - a known limit.

## Spark windows

| Result | Window | Why |
|--------|--------|-----|
| Stars per repo | sliding 10 min, step 1 min | "stars in the last 10 minutes", refreshed every minute |
| Bot share | tumbling 1 min | smooth time chart |
| Event types | tumbling 5 min | fewer, bigger buckets |
| Dropped | tumbling 1 min | same x-axis as the bot share, so "kept vs dropped" lines up |

Event time = `created_at` of the GitHub event (fallback: Kafka timestamp). Watermark = 10 minutes.

## Known limits (good to mention in the presentation)

- Without a token GitHub allows 60 requests/hour, and one page holds up to 100 events, so the pipeline samples the event stream (it does not see every event on GitHub).
- `complete` mode keeps all windows in memory. Fine for a demo; for days of data use `update` mode with a table store.
- The views live in Spark memory. After a Spark restart they are empty until the first micro-batch re-creates them from the checkpoint.
- NiFi's duplicate cache is in memory, so after a NiFi restart some already-seen events can be published again (see the restart test).
