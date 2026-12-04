# Superset - dashboard (connected directly to Spark)

**URL:** http://localhost:8088  |  **Login:** `admin` / `admin`  |  **Version:** 4.0.2
**Dashboard:** http://localhost:8088/superset/dashboard/github-star-rush/

## How Superset reaches Spark (no database)

```
Superset  --PyHive (Thrift)-->  Spark Thrift Server (spark:10000)  -->  global_temp views in the running Spark job
```
- Connection string: `hive://superset@spark:10000/default?auth=NOSASL`
- The Spark job starts the Thrift Server itself (`HiveThriftServer2.startWithContext`) and publishes its result tables as `global_temp.*` views.
- The `Dockerfile` adds the driver (`pyhive`, `thrift`) to the official Superset image.
- Superset keeps only its own settings (users, charts) in a small SQLite file in a Docker volume. Your data is not stored there.

## What `create_dashboard.py` builds (automatically, service `superset-setup`)

**6 datasets** (virtual datasets = SQL on the Spark views): `gsr_kpis`, `gsr_bot_share`, `gsr_actor_mix`, `gsr_top_repos`, `gsr_event_types`, `gsr_kept_dropped`.

**13 charts**

| Row | Charts |
|-----|--------|
| Banner | Title + pipeline description |
| KPIs | Records kept, Records dropped, Stars seen, Bot events, Human events, Bot share % |
| Trends | Bot share per minute (area line), Bots vs humans per minute (stacked bars) |
| Star rush | Top repos (horizontal bars), Star leaderboard (table with bars) |
| Mix | Event types (donut), Bots vs humans by event type, Kept vs dropped records |

**Design:** light page background, white rounded cards with soft shadows, gradient banner,
fixed colours (Bot = amber, Human = blue, Kept = green, Dropped = red), auto-refresh every 10 s.
The style is a CSS block in `create_dashboard.py` (`DASHBOARD_CSS`). You can also edit it in the UI:
dashboard -> **Edit dashboard** -> **...** -> **Edit CSS**.

## Common tasks

| Task | How |
|------|-----|
| Rebuild the dashboard | `docker compose run --rm superset-setup` (deletes and recreates charts, safe to repeat) |
| Try your own SQL | Superset -> **SQL Lab** -> database "Spark - GitHub stream" -> `SELECT * FROM global_temp.bot_share` |
| Change refresh time | Dashboard -> **...** -> **Set auto-refresh interval** |
| Add the connection by hand | **Settings -> Database connections -> + Database -> Apache Spark SQL**, URI above |
| Take screenshots | Dashboard -> **...** -> **Download as image** |

## Troubleshooting

- *"Could not load database driver":* the image was not built. Run `docker compose up -d --build`.
- *Empty charts:* data needs 2-3 minutes after the start (poll + first micro-batch). Check `docker compose logs spark`.
- *After `docker compose restart spark` charts are empty for ~10 s:* normal, the views are re-created.
- *`superset-setup` failed:* run `docker compose logs superset-setup`, fix the cause, then `docker compose run --rm superset-setup`.
- *Chart looks wrong:* open it (click the chart title) -> adjust in the Explore view -> **Save**.
