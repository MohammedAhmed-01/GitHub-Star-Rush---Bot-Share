# Apache Superset - the live dashboard

Superset is the **last stage** of the pipeline. It connects directly to Spark and shows the results as a live dashboard.

```
GitHub API ──► NiFi ──► Kafka ──► Spark ──► Superset
                                           (you are here)
```

## What Superset does in this project

- Connects to the **Spark Thrift Server** (`hive://spark:10000`). There is no other database between them.
- Runs SQL on the Spark views (`global_temp.*`) and draws charts.
- **Refreshes** the dashboard automatically every 10 seconds.

Everything is created **automatically** by the container `superset-setup` (script `create_dashboard.py`). You do not need to click anything.

## Dashboard: "GitHub Star Rush & Bot Share - Live"

16 charts in 5 sections, built from 10 datasets:

| Section | Charts |
|---|---|
| **Key metrics** (6 cards) | Records kept, Records dropped, Stars seen, Active repositories, Bot events, Bot share % |
| **Live trends** | Bot share per minute (area line), Bots vs humans per minute (stacked bars) |
| **Star rush** | Top repos (last 60 min), Star leaderboard (all time) |
| **Repository activity** | Hot repos - bots vs humans (bars), Hot repos - activity table |
| **Event mix and data quality** | Event types (donut), Bots vs humans by event type (horizontal bars), Why NiFi dropped records (donut), Kept vs dropped records (stacked bars) |

The top of the page is an HTML banner that shows the pipeline: GitHub API -> NiFi -> Kafka -> Spark -> Thrift Server -> Superset.

## Files in this folder

| File | Purpose |
|---|---|
| `create_dashboard.py` | Connects Superset to Spark, creates the datasets, charts, layout, CSS and banner through the Superset REST API. Safe to run again (it deletes the old dashboard first). |
| `superset_config.py` | Superset settings: refresh intervals, colour palette `GSR palette`, theme, and HTML inline styles for the banner. |
| `Dockerfile` (if present) | Image of Superset with the Spark (`pyhive`) driver. |

## Open Superset

- Dashboard: http://localhost:8088/superset/dashboard/github-star-rush/
- Login: `admin` / `admin`
- SQL Lab (run your own SQL on Spark): menu **SQL -> SQL Lab**, database `Spark - GitHub stream`

Example query:
```sql
SELECT * FROM global_temp.hot_repos
```

## Change the design and rebuild

1. Edit `create_dashboard.py` (charts, colours, CSS, banner text) or `superset_config.py`.
2. If you changed `superset_config.py`, restart Superset first:
   ```bash
   docker compose up -d --build superset
   ```
3. Rebuild the dashboard:
   ```bash
   docker compose run --rm superset-setup
   ```
4. Hard refresh the browser: `Ctrl + Shift + R`.

## Settings (`.env`)

| Variable | Default | Meaning |
|---|---|---|
| `SUPERSET_ADMIN_USER` | `admin` | Login name |
| `SUPERSET_ADMIN_PASSWORD` | `admin` | Password (change it outside a demo) |
| `SUPERSET_SECRET_KEY` | `change-me` | Signs the login cookies |
| `STAR_WINDOW_MIN` | `60` | Shown in the banner and chart titles |

## Common problems

| Problem | Fix |
|---|---|
| The dashboard is empty | Wait. Spark needs about 1 minute, NiFi 3-5 minutes. Check `docker compose logs superset-setup \| tail`. |
| The banner looks like plain text | Superset removed the inline styles. Check that `superset_config.py` contains `HTML_SANITIZATION_SCHEMA_EXTENSIONS`, restart Superset, rebuild the dashboard. |
| The "Star rush" charts show one repo or are empty | GitHub's feed has few stars. See the Spark README. |
| An old dashboard stays after I changed the code | Run `docker compose run --rm superset-setup` again. |
