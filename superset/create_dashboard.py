"""
create_dashboard.py - builds the Superset dashboard automatically.

Steps:
  1. wait until Superset and the Spark Thrift Server are ready
  2. connect Superset to Spark   (hive://spark:10000)  <- direct, no database
  3. create 6 datasets           (each one is an SQL query on a Spark view)
  4. create 13 charts
  5. put the charts on one dashboard with a nice style (CSS) and auto-refresh

It runs once inside the 'superset-setup' container and can be run again safely
(it deletes the old charts and dashboard first).
"""

import json
import os
import sys
import time

import requests
from pyhive import hive

SUPERSET = os.getenv("SUPERSET_URL", "http://superset:8088")
ADMIN_USER = os.getenv("SUPERSET_ADMIN_USER", "admin")
ADMIN_PASSWORD = os.getenv("SUPERSET_ADMIN_PASSWORD", "admin")
SPARK_HOST = os.getenv("SPARK_HOST", "spark")
SPARK_PORT = int(os.getenv("SPARK_THRIFT_PORT", "10000"))

# This is the "connection string" that links Superset directly to Spark
SPARK_URI = f"hive://superset@{SPARK_HOST}:{SPARK_PORT}/default?auth=NOSASL"
DB_NAME = "Spark - GitHub stream"
DASHBOARD_SLUG = "github-star-rush"
DASHBOARD_TITLE = "GitHub Star Rush & Bot Share - Live"

# ---------------------------------------------------------------------------
# The datasets: each one is a SQL query on the Spark views (global_temp.*)
# "last 60 minutes" filter keeps the time charts readable
# ---------------------------------------------------------------------------
LAST_HOUR = (
    "window_start >= (SELECT MAX(window_start) FROM global_temp.bot_share)"
    " - INTERVAL 60 MINUTES"
)

DATASETS = {
    "gsr_kpis": """
        SELECT
          (SELECT COALESCE(SUM(total_events), 0) FROM global_temp.bot_share)      AS kept_events,
          (SELECT COALESCE(SUM(dropped_events), 0) FROM global_temp.dropped_events) AS dropped_events,
          (SELECT COALESCE(SUM(events), 0) FROM global_temp.event_mix
                  WHERE event_type = 'WatchEvent')                                AS stars,
          (SELECT COALESCE(SUM(bot_events), 0) FROM global_temp.bot_share)        AS bot_events,
          (SELECT COALESCE(SUM(human_events), 0) FROM global_temp.bot_share)      AS human_events,
          (SELECT COALESCE(ROUND(SUM(bot_events) * 100 / SUM(total_events), 1), 0)
                  FROM global_temp.bot_share)                                     AS bot_share_pct
    """,
    "gsr_bot_share": f"""
        SELECT window_label, bot_share_pct, total_events, bot_events, human_events
        FROM global_temp.bot_share WHERE {LAST_HOUR}
    """,
    "gsr_actor_mix": f"""
        SELECT window_label, 'Bot' AS actor_type, bot_events AS events
        FROM global_temp.bot_share WHERE {LAST_HOUR}
        UNION ALL
        SELECT window_label, 'Human' AS actor_type, human_events AS events
        FROM global_temp.bot_share WHERE {LAST_HOUR}
    """,
    "gsr_top_repos": """
        SELECT rank, repo, star_count FROM global_temp.top_repos
    """,
    "gsr_event_types": """
        SELECT event_type, actor_type, SUM(events) AS events
        FROM global_temp.event_mix GROUP BY event_type, actor_type
    """,
    "gsr_kept_dropped": f"""
        SELECT window_label, 'Kept' AS status, total_events AS records
        FROM global_temp.bot_share WHERE {LAST_HOUR}
        UNION ALL
        SELECT window_label, 'Dropped' AS status, SUM(dropped_events) AS records
        FROM global_temp.dropped_events WHERE {LAST_HOUR} GROUP BY window_label
    """,
}

# Colours used by the charts (same name = same colour everywhere)
LABEL_COLORS = {
    "Bot": "#F59E0B",
    "Human": "#3B82F6",
    "Kept": "#10B981",
    "Dropped": "#EF4444",
    "Bot share %": "#F59E0B",
    "Stars": "#6366F1",
}

# Extra style for the dashboard (light, clean cards, gradient banner)
DASHBOARD_CSS = """
body, .dashboard { background: #F3F5FA !important; }
.dashboard-component-chart-holder {
  background: #FFFFFF !important; border-radius: 14px !important;
  border: 1px solid #E3E8F2 !important; box-shadow: 0 4px 14px rgba(30,41,90,0.07) !important;
}
.dashboard-component-chart-holder:hover { box-shadow: 0 8px 22px rgba(30,41,90,0.15) !important; }
.dashboard-markdown, .dashboard-component-markdown {
  background: linear-gradient(120deg, #1E3A8A 0%, #4F46E5 55%, #7C3AED 100%) !important;
  border-radius: 14px !important;
}
.dashboard-markdown *, .dashboard-component-markdown * { color: #FFFFFF !important; }
.dashboard-markdown h1 { font-size: 30px !important; font-weight: 800 !important; margin-bottom: 4px !important; }
.header-title, .chart-header .header-title { font-weight: 700 !important; color: #1F2A55 !important; }
"""

BANNER_TEXT = (
    "# GitHub Star Rush & Bot Share\n"
    "**Live pipeline:** GitHub API → Apache NiFi → Apache Kafka → Spark Structured Streaming "
    "→ Spark Thrift Server → Superset\n\n"
    "Auto-refresh every 10 s  |  Bot = account name ending in `[bot]`  |  "
    "No user names are stored, only counts"
)


# ---------------------------------------------------------------------------
# Small helper functions
# ---------------------------------------------------------------------------
session = requests.Session()


def api(method, path, body=None, params=None):
    """Call the Superset REST API and return the JSON answer."""
    response = session.request(
        method, SUPERSET + path, json=body, params=params, timeout=120
    )
    if response.status_code >= 300:
        print(f"ERROR {method} {path} -> {response.status_code}\n{response.text}")
        sys.exit(1)
    return response.json() if response.text else {}


def wait_for_superset():
    print("Waiting for Superset ...")
    for _ in range(60):
        try:
            if requests.get(SUPERSET + "/health", timeout=5).status_code == 200:
                return
        except requests.exceptions.RequestException:
            pass
        time.sleep(5)
    sys.exit("Superset did not start.")


def wait_for_spark():
    """Wait until the Thrift Server answers and the Spark views exist."""
    print("Waiting for the Spark Thrift Server ...")
    for _ in range(120):
        try:
            conn = hive.connect(
                host=SPARK_HOST, port=SPARK_PORT, username="superset", auth="NOSASL"
            )
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM global_temp.bot_share")
            cursor.fetchall()
            print("Spark is ready.")
            return
        except Exception as error:  # still starting -> try again
            print("  not ready yet:", str(error)[:80])
            time.sleep(10)
    sys.exit("Spark Thrift Server is not reachable.")


def login():
    answer = api(
        "POST",
        "/api/v1/security/login",
        {
            "username": ADMIN_USER,
            "password": ADMIN_PASSWORD,
            "provider": "db",
            "refresh": True,
        },
    )
    session.headers["Authorization"] = "Bearer " + answer["access_token"]


def find_ids(endpoint, column, operator, value):
    """Search objects by a column value. Superset uses the 'rison' format for filters."""
    query = f"(filters:!((col:{column},opr:{operator},value:'{value}')),page_size:100)"
    answer = api("GET", endpoint, params={"q": query})
    return [item["id"] for item in answer.get("result", [])]


def clean_old_objects():
    """Delete the objects of a previous run (dashboard, then charts, then datasets)."""
    for dash_id in find_ids("/api/v1/dashboard/", "slug", "eq", DASHBOARD_SLUG):
        api("DELETE", f"/api/v1/dashboard/{dash_id}")
    for chart_id in find_ids("/api/v1/chart/", "slice_name", "ct", "GSR - "):
        api("DELETE", f"/api/v1/chart/{chart_id}")
    for ds_id in find_ids("/api/v1/dataset/", "table_name", "ct", "gsr_"):
        api("DELETE", f"/api/v1/dataset/{ds_id}")


def get_or_create_database():
    ids = find_ids("/api/v1/database/", "database_name", "eq", DB_NAME)
    if ids:
        return ids[0]
    answer = api(
        "POST",
        "/api/v1/database/",
        {
            "database_name": DB_NAME,
            "sqlalchemy_uri": SPARK_URI,
            "expose_in_sqllab": True,
        },
    )
    return answer["id"]


def create_dataset(db_id, name, sql):
    answer = api(
        "POST",
        "/api/v1/dataset/",
        {
            "database": db_id,
            "schema": "default",
            "table_name": name,
            "sql": sql.strip(),
        },
    )
    return answer["id"]


def metric(sql_expression, label):
    """An SQL metric, for example metric('MAX(star_count)', 'Stars')."""
    return {
        "expressionType": "SQL",
        "sqlExpression": sql_expression,
        "label": label,
        "hasCustomLabel": True,
        "optionName": "metric_" + label.replace(" ", "_"),
    }


def create_chart(dash_id, ds_id, title, viz_type, params):
    """Create one chart and attach it to the dashboard."""
    form = {
        "viz_type": viz_type,
        "datasource": f"{ds_id}__table",
        "adhoc_filters": [],
        "extra_form_data": {},
        "row_limit": 1000,
    }
    form.update(params)
    answer = api(
        "POST",
        "/api/v1/chart/",
        {
            "slice_name": "GSR - " + title,
            "viz_type": viz_type,
            "datasource_id": ds_id,
            "datasource_type": "table",
            "params": json.dumps(form),
            "dashboards": [dash_id],
        },
    )
    return answer["id"]


# ---------------------------------------------------------------------------
# Chart "recipes" (one small function per chart type)
# ---------------------------------------------------------------------------
def kpi(dash_id, ds, title, column, label, subtitle, number_format="SMART_NUMBER"):
    return create_chart(
        dash_id,
        ds,
        title,
        "big_number_total",
        {
            "metric": metric(f"MAX({column})", label),
            "subheader": subtitle,
            "y_axis_format": number_format,
            "header_font_size": 0.5,
            "subheader_font_size": 0.15,
            "time_range": "No filter",
        },
    )


def bar_chart(
    dash_id,
    ds,
    title,
    x_column,
    group_column,
    metric_sql,
    metric_label,
    horizontal=False,
    stacked=False,
    sort_by=None,
    sort_asc=True,
    limit=1000,
):
    params = {
        "x_axis": x_column,
        "x_axis_force_categorical": True,
        "x_axis_sort": sort_by or x_column,
        "x_axis_sort_asc": sort_asc,
        "metrics": [metric(metric_sql, metric_label)],
        "groupby": [group_column] if group_column else [],
        "orientation": "horizontal" if horizontal else "vertical",
        "stack": "Stack" if stacked else None,
        "row_limit": limit,
        "show_legend": bool(group_column),
        "show_value": horizontal,
        "color_scheme": "supersetColors",
        "rich_tooltip": True,
        "y_axis_format": "SMART_NUMBER",
        "time_range": "No filter",
    }
    return create_chart(dash_id, ds, title, "echarts_timeseries_bar", params)


def line_chart(dash_id, ds, title, x_column, metric_sql, metric_label):
    return create_chart(
        dash_id,
        ds,
        title,
        "echarts_timeseries_line",
        {
            "x_axis": x_column,
            "x_axis_force_categorical": True,
            "x_axis_sort": x_column,
            "x_axis_sort_asc": True,
            "metrics": [metric(metric_sql, metric_label)],
            "groupby": [],
            "seriesType": "smooth",
            "area": True,
            "opacity": 0.3,
            "markerEnabled": True,
            "show_legend": False,
            "rich_tooltip": True,
            "y_axis_format": ".1f",
            "color_scheme": "supersetColors",
            "time_range": "No filter",
        },
    )


def donut_chart(dash_id, ds, title, group_column, metric_sql, metric_label):
    return create_chart(
        dash_id,
        ds,
        title,
        "pie",
        {
            "groupby": [group_column],
            "metric": metric(metric_sql, metric_label),
            "donut": True,
            "innerRadius": 55,
            "outerRadius": 80,
            "show_labels": True,
            "label_type": "key_percent",
            "show_legend": True,
            "legendOrientation": "bottom",
            "color_scheme": "supersetColors",
            "time_range": "No filter",
        },
    )


def table_chart(dash_id, ds, title, columns, order_column):
    return create_chart(
        dash_id,
        ds,
        title,
        "table",
        {
            "query_mode": "raw",
            "all_columns": columns,
            "groupby": [],
            "metrics": [],
            "order_by_cols": [json.dumps([order_column, True])],
            "row_limit": 10,
            "show_cell_bars": True,
            "include_search": False,
            "time_range": "No filter",
        },
    )


# ---------------------------------------------------------------------------
# The dashboard layout
# ---------------------------------------------------------------------------
def build_layout(rows):
    """
    rows = list of rows. Each row = list of (kind, id_or_text, name, width, height).
    Superset stores the layout as a dictionary called position_json.
    """
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": [],
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {
            "id": "HEADER_ID",
            "type": "HEADER",
            "meta": {"text": DASHBOARD_TITLE},
        },
    }
    for r, row in enumerate(rows, start=1):
        row_id = f"ROW-{r}"
        layout["GRID_ID"]["children"].append(row_id)
        children = []
        for c, (kind, value, name, width, height) in enumerate(row, start=1):
            comp_id = f"{kind}-{r}-{c}"
            children.append(comp_id)
            meta = {"width": width, "height": height}
            if kind == "CHART":
                meta.update(
                    {"chartId": value, "sliceName": name, "sliceNameOverride": name}
                )
            else:  # MARKDOWN banner
                meta.update({"code": value})
            layout[comp_id] = {
                "type": kind,
                "id": comp_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": meta,
            }
        layout[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": children,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
    return layout


def main():
    wait_for_superset()
    wait_for_spark()
    login()
    clean_old_objects()

    # 1. Connect Superset directly to Spark
    db_id = get_or_create_database()
    print("Superset is connected to Spark:", SPARK_URI)

    # 2. Datasets
    ds = {name: create_dataset(db_id, name, sql) for name, sql in DATASETS.items()}
    print("Datasets created:", list(ds))

    # 3. Dashboard (empty first, we need its id for the charts)
    dash_id = api(
        "POST",
        "/api/v1/dashboard/",
        {"dashboard_title": DASHBOARD_TITLE, "slug": DASHBOARD_SLUG, "published": True},
    )["id"]

    # 4. Charts
    k = ds["gsr_kpis"]
    c = {}
    c["kept"] = kpi(
        dash_id, k, "Records kept", "kept_events", "Kept", "passed the NiFi filter"
    )
    c["dropped"] = kpi(
        dash_id,
        k,
        "Records dropped",
        "dropped_events",
        "Dropped",
        "duplicates + not relevant",
    )
    c["stars"] = kpi(dash_id, k, "Stars seen", "stars", "Stars", "WatchEvent records")
    c["bots"] = kpi(
        dash_id, k, "Bot events", "bot_events", "Bots", "account name ends with [bot]"
    )
    c["humans"] = kpi(
        dash_id, k, "Human events", "human_events", "Humans", "all other accounts"
    )
    c["share"] = kpi(
        dash_id,
        k,
        "Bot share (%)",
        "bot_share_pct",
        "Share",
        "of all kept events",
        ".1f",
    )

    c["line"] = line_chart(
        dash_id,
        ds["gsr_bot_share"],
        "Bot share per minute",
        "window_label",
        "MAX(bot_share_pct)",
        "Bot share %",
    )
    c["mix"] = bar_chart(
        dash_id,
        ds["gsr_actor_mix"],
        "Bots vs humans per minute",
        "window_label",
        "actor_type",
        "SUM(events)",
        "Events",
        stacked=True,
    )
    c["top_bar"] = bar_chart(
        dash_id,
        ds["gsr_top_repos"],
        "Star rush - top repos (sliding window)",
        "repo",
        None,
        "MAX(star_count)",
        "Stars",
        horizontal=True,
        sort_by="Stars",
        sort_asc=False,
        limit=10,
    )
    c["top_table"] = table_chart(
        dash_id,
        ds["gsr_top_repos"],
        "Star leaderboard",
        ["rank", "repo", "star_count"],
        "rank",
    )
    c["donut"] = donut_chart(
        dash_id,
        ds["gsr_event_types"],
        "Event types",
        "event_type",
        "SUM(events)",
        "Events",
    )
    c["by_type"] = bar_chart(
        dash_id,
        ds["gsr_event_types"],
        "Bots vs humans by event type",
        "event_type",
        "actor_type",
        "SUM(events)",
        "Events",
        stacked=True,
    )
    c["kd"] = bar_chart(
        dash_id,
        ds["gsr_kept_dropped"],
        "Kept vs dropped records",
        "window_label",
        "status",
        "SUM(records)",
        "Records",
        stacked=True,
    )
    print("Charts created:", len(c))

    # 5. Layout: banner, 6 KPI cards, then the charts (a row is 12 columns wide)
    def chart(key, name, width, height):
        return ("CHART", c[key], name, width, height)

    rows = [
        [("MARKDOWN", BANNER_TEXT, "banner", 12, 14)],
        [
            chart("kept", "Records kept", 2, 18),
            chart("dropped", "Records dropped", 2, 18),
            chart("stars", "Stars seen", 2, 18),
            chart("bots", "Bot events", 2, 18),
            chart("humans", "Human events", 2, 18),
            chart("share", "Bot share (%)", 2, 18),
        ],
        [
            chart("line", "Bot share per minute", 6, 42),
            chart("mix", "Bots vs humans per minute", 6, 42),
        ],
        [
            chart("top_bar", "Star rush - top repos (sliding window)", 6, 42),
            chart("top_table", "Star leaderboard", 6, 42),
        ],
        [
            chart("donut", "Event types", 4, 42),
            chart("by_type", "Bots vs humans by event type", 4, 42),
            chart("kd", "Kept vs dropped records", 4, 42),
        ],
    ]
    metadata = {
        "refresh_frequency": 10,
        "color_scheme": "supersetColors",
        "label_colors": LABEL_COLORS,
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "shared_label_colors": {},
    }
    api(
        "PUT",
        f"/api/v1/dashboard/{dash_id}",
        {
            "position_json": json.dumps(build_layout(rows)),
            "json_metadata": json.dumps(metadata),
            "css": DASHBOARD_CSS,
            "published": True,
        },
    )

    print("\nDONE. Open your dashboard:")
    print(
        f"  http://localhost:8088/superset/dashboard/{DASHBOARD_SLUG}/   (login: {ADMIN_USER} / {ADMIN_PASSWORD})"
    )


if __name__ == "__main__":
    main()
