"""
create_dashboard.py - builds the Superset dashboard automatically.

Steps:
  1. wait until Superset and the Spark Thrift Server are ready
  2. connect Superset to Spark   (hive://spark:10000)  <- direct, no database
  3. create 10 datasets          (each one is an SQL query on a Spark view)
  4. create 16 charts
  5. put the charts on one dashboard with a professional style (CSS) and auto-refresh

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
STAR_WINDOW = os.getenv("STAR_WINDOW_MIN", "60")

# This is the "connection string" that links Superset directly to Spark
SPARK_URI = f"hive://superset@{SPARK_HOST}:{SPARK_PORT}/default?auth=NOSASL"
DB_NAME = "Spark - GitHub stream"
DASHBOARD_SLUG = "github-star-rush"
DASHBOARD_TITLE = "GitHub Star Rush & Bot Share - Live"
PALETTE = "gsrColors"  # defined in superset_config.py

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
          (SELECT COALESCE(MAX(repos_seen), 0) FROM global_temp.repo_count)       AS repos_seen,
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
    "gsr_top_alltime": """
        SELECT rank, repo, star_count FROM global_temp.top_repos_all
    """,
    "gsr_hot_repos": """
        SELECT rank, repo, events, bot_events, human_events FROM global_temp.hot_repos
    """,
    "gsr_hot_actor": """
        SELECT repo, 'Bot' AS actor_type, bot_events AS events FROM global_temp.hot_repos
        UNION ALL
        SELECT repo, 'Human' AS actor_type, human_events AS events FROM global_temp.hot_repos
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
    "gsr_dropped_reason": """
        SELECT reason, SUM(dropped_events) AS dropped
        FROM global_temp.dropped_events GROUP BY reason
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
    "Events": "#4F46E5",
    "duplicate": "#EF4444",
    "not_relevant": "#F97316",
}

# Style of the whole dashboard: soft background, white cards with a coloured top line,
# deep-blue gradient banner, rounded corners, hover lift.
DASHBOARD_CSS = """
body, .dashboard, .dashboard-content {
  background: linear-gradient(180deg, #EEF2FF 0%, #F6F8FC 280px, #F3F5FA 100%) !important;
  font-family: Inter, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif !important;
}

/* ---- cards ---- */
.dashboard-component-chart-holder {
  background: #FFFFFF !important;
  border-radius: 16px !important;
  border: 1px solid #E4E9F5 !important;
  border-top: 4px solid #4F46E5 !important;
  box-shadow: 0 6px 18px rgba(30, 41, 90, 0.07) !important;
  transition: transform .18s ease, box-shadow .18s ease;
  overflow: hidden;
}
.dashboard-component-chart-holder:hover {
  transform: translateY(-3px);
  box-shadow: 0 14px 30px rgba(30, 41, 90, 0.16) !important;
}
.dashboard-component-chart-holder .header-title,
.chart-header .header-title {
  font-weight: 700 !important;
  letter-spacing: .2px;
  color: #1F2A55 !important;
}

/* ---- KPI cards (row 3): tinted gradient, thick accent bar, coloured number, soft circle ---- */
.grid-row:nth-of-type(3) .dashboard-component-chart-holder {
  border: 1px solid #E4E9F5 !important;
  border-left: 7px solid var(--kpi, #4F46E5) !important;
  background: linear-gradient(135deg, #FFFFFF 0%, var(--kpi-tint, #F5F7FF) 100%) !important;
  position: relative;
}
.grid-row:nth-of-type(3) .dashboard-component-chart-holder::after {
  content: ""; position: absolute; right: -30px; top: -30px; width: 110px; height: 110px;
  border-radius: 50%; background: var(--kpi, #4F46E5); opacity: .10; pointer-events: none;
}
.grid-row:nth-of-type(3) > div:nth-child(1) .dashboard-component-chart-holder { --kpi: #10B981; --kpi-tint: #ECFDF5; }
.grid-row:nth-of-type(3) > div:nth-child(2) .dashboard-component-chart-holder { --kpi: #EF4444; --kpi-tint: #FEF2F2; }
.grid-row:nth-of-type(3) > div:nth-child(3) .dashboard-component-chart-holder { --kpi: #6366F1; --kpi-tint: #EEF2FF; }
.grid-row:nth-of-type(3) > div:nth-child(4) .dashboard-component-chart-holder { --kpi: #0EA5E9; --kpi-tint: #F0F9FF; }
.grid-row:nth-of-type(3) > div:nth-child(5) .dashboard-component-chart-holder { --kpi: #F59E0B; --kpi-tint: #FFFBEB; }
.grid-row:nth-of-type(3) > div:nth-child(6) .dashboard-component-chart-holder { --kpi: #F97316; --kpi-tint: #FFF7ED; }
.grid-row:nth-of-type(3) .dashboard-component-chart-holder .header-title {
  font-size: 12px !important; text-transform: uppercase; letter-spacing: 1.2px;
  color: #64748B !important; font-weight: 700 !important;
}
.grid-row:nth-of-type(3) .header-line,
.grid-row:nth-of-type(3) .header-line span,
.grid-row:nth-of-type(3) .big-number-total { color: var(--kpi, #4F46E5) !important; font-weight: 800 !important; }
.grid-row:nth-of-type(3) .subheader-line { color: #94A3B8 !important; font-weight: 600 !important; }

/* ---- section headers (markdown HTML) ---- */
.gsr-sec {
  background: linear-gradient(90deg, #FFFFFF 0%, rgba(255,255,255,0) 100%);
  border-radius: 12px;
}
.dashboard-markdown h2, .dashboard-component-markdown h2 {
  margin: 0 !important; font-size: 22px !important; font-weight: 800 !important;
  color: #1F2A55 !important; letter-spacing: .2px;
}
.dashboard-markdown .gsr-sec p, .dashboard-component-markdown .gsr-sec p {
  margin: 2px 0 0 0 !important; color: #64748B !important; font-size: 13px !important;
}

/* ---- markdown blocks (banner + section headers) ----
   The HTML inside the block carries its own colours, so the container is transparent. */
.dashboard-markdown, .dashboard-component-markdown,
.dashboard-markdown .markdown, .dashboard-component-markdown .markdown {
  background: transparent !important;
  border: none !important;
  box-shadow: none !important;
  padding: 0 !important;
  overflow: visible !important;
}

/* ---- chart card titles ---- */
.dashboard-component-chart-holder .chart-header {
  border-bottom: 1px solid #EEF1FA;
  padding-bottom: 4px;
}
.dashboard-component-chart-holder .header-title { font-size: 15px !important; }

/* ---- tables ---- */
.dashboard table thead th {
  background: #F1F4FD !important; color: #1F2A55 !important;
  font-weight: 700 !important; text-transform: uppercase; font-size: 11px; letter-spacing: .6px;
}
.dashboard table tbody tr:hover td { background: #F7F8FF !important; }
"""

FONT = "Inter,'Segoe UI',Roboto,'Helvetica Neue',Arial,sans-serif"


def chip(text, bg="rgba(255,255,255,0.16)", color="#FFFFFF"):
    return (
        f'<span style="display:inline-block;background:{bg};color:{color};'
        'border-radius:999px;padding:5px 14px;margin:3px 4px 3px 0;'
        f'font-size:13px;font-weight:600;border:1px solid rgba(255,255,255,0.25)">{text}</span>'
    )


def arrow():
    return '<span style="color:#A5B4FC;font-weight:800;margin:0 2px">&#10132;</span>'


# Headline banner: HTML with inline styles (needs HTML_SANITIZATION_SCHEMA_EXTENSIONS in superset_config.py)
BANNER_TEXT = (
    f'<div style="font-family:{FONT};background:linear-gradient(120deg,#0F172A 0%,#1E3A8A 45%,#4F46E5 80%,#7C3AED 100%);'
    'border-radius:20px;padding:28px 36px;color:#FFFFFF;box-shadow:0 12px 30px rgba(30,41,90,0.30)">'
    '<div style="font-size:12px;letter-spacing:3px;font-weight:700;color:#A5B4FC;text-transform:uppercase">'
    '&#9679; LIVE &nbsp;|&nbsp; REAL-TIME STREAMING ANALYTICS</div>'
    '<div style="font-size:38px;font-weight:800;margin:6px 0 4px 0;color:#FFFFFF;line-height:1.15">'
    'GitHub Star Rush &amp; Bot Share</div>'
    '<div style="font-size:16px;color:#C7D2FE;margin-bottom:18px">'
    'Which repositories collect stars the fastest, and how much of GitHub activity comes from bots</div>'
    '<div>'
    + chip("GitHub API") + arrow() + chip("Apache NiFi") + arrow() + chip("Apache Kafka") + arrow()
    + chip("Spark Streaming") + arrow() + chip("Thrift Server") + arrow() + chip("Superset")
    + '</div>'
    '<div style="margin-top:14px;font-size:13px;color:#C7D2FE">'
    f'Auto-refresh 10 s &nbsp;&bull;&nbsp; Bot = account name ending in [bot] &nbsp;&bull;&nbsp; '
    f'Star window = last {STAR_WINDOW} min (sliding) &nbsp;&bull;&nbsp; No user names stored, only counts'
    '</div></div>'
)


def section(title, subtitle, color):
    """Section heading above a row of charts (HTML; the .gsr-sec CSS adds the finishing touch)."""
    return (
        f'<div class="gsr-sec" style="--c:{color};border-left:8px solid {color};'
        f'padding:8px 18px;font-family:{FONT}">'
        f'<h2 style="margin:0;font-size:22px;font-weight:800;color:#1F2A55">{title}</h2>'
        f'<p style="margin:2px 0 0 0;font-size:13px;color:#64748B">{subtitle}</p></div>'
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
            # every view the dashboard needs must exist (they are created at Spark start)
            for view in ("bot_share", "top_repos", "top_repos_all", "hot_repos", "repo_count"):
                cursor.execute(f"SELECT COUNT(*) FROM global_temp.{view}")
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
        "legendOrientation": "top",
        "show_value": horizontal,
        "color_scheme": PALETTE,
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
            "color_scheme": PALETTE,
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
            "color_scheme": PALETTE,
            "time_range": "No filter",
        },
    )


def table_chart(dash_id, ds, title, columns, order_column, ascending=True):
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
            "order_by_cols": [json.dumps([order_column, ascending])],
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
    c["repos"] = kpi(
        dash_id, k, "Active repositories", "repos_seen", "Repos", "different repos seen"
    )
    c["bots"] = kpi(
        dash_id, k, "Bot events", "bot_events", "Bots", "account name ends with [bot]"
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
    c["top_window"] = bar_chart(
        dash_id,
        ds["gsr_top_repos"],
        f"Star rush - top repos (last {STAR_WINDOW} min)",
        "repo",
        None,
        "MAX(star_count)",
        "Stars",
        horizontal=True,
        sort_by="Stars",
        sort_asc=False,
        limit=10,
    )
    c["top_all"] = bar_chart(
        dash_id,
        ds["gsr_top_alltime"],
        "Star leaderboard - all time since start",
        "repo",
        None,
        "MAX(star_count)",
        "Stars",
        horizontal=True,
        sort_by="Stars",
        sort_asc=False,
        limit=10,
    )
    c["hot_bar"] = bar_chart(
        dash_id,
        ds["gsr_hot_actor"],
        "Hot repos - bots vs humans",
        "repo",
        "actor_type",
        "SUM(events)",
        "Events",
        horizontal=True,
        stacked=True,
        sort_by="Events",
        sort_asc=False,
        limit=20,
    )
    c["hot_table"] = table_chart(
        dash_id,
        ds["gsr_hot_repos"],
        "Hot repos - activity table",
        ["rank", "repo", "events", "bot_events", "human_events"],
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
        horizontal=True,
        stacked=True,
        sort_by="Events",
        sort_asc=False,
        limit=20,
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
    c["reason"] = donut_chart(
        dash_id,
        ds["gsr_dropped_reason"],
        "Why NiFi dropped records",
        "reason",
        "SUM(dropped)",
        "Dropped",
    )
    print("Charts created:", len(c))

    # 5. Layout: banner, 6 KPI cards, then the charts (a row is 12 columns wide)
    def chart(key, name, width, height):
        return ("CHART", c[key], name, width, height)

    def head(title, subtitle, color):
        return [("MARKDOWN", section(title, subtitle, color), title, 12, 8)]

    rows = [
        [("MARKDOWN", BANNER_TEXT, "banner", 12, 24)],
        head("Key metrics", "Totals since the pipeline started", "#10B981"),
        [
            chart("kept", "Records kept", 2, 18),
            chart("dropped", "Records dropped", 2, 18),
            chart("stars", "Stars seen", 2, 18),
            chart("repos", "Active repositories", 2, 18),
            chart("bots", "Bot events", 2, 18),
            chart("share", "Bot share (%)", 2, 18),
        ],
        head("Live trends", "Bot activity minute by minute", "#F59E0B"),
        [
            chart("line", "Bot share per minute", 6, 44),
            chart("mix", "Bots vs humans per minute", 6, 44),
        ],
        head("Star rush", "Which repositories collect stars the fastest", "#6366F1"),
        [
            chart("top_window", f"Star rush - top repos (last {STAR_WINDOW} min)", 6, 46),
            chart("top_all", "Star leaderboard - all time since start", 6, 46),
        ],
        head("Repository activity", "Most active repositories and who drives them", "#0EA5E9"),
        [
            chart("hot_bar", "Hot repos - bots vs humans", 6, 50),
            chart("hot_table", "Hot repos - activity table", 6, 50),
        ],
        head("Event mix and data quality", "What happens on GitHub and what NiFi filters out", "#EF4444"),
        [
            chart("donut", "Event types", 4, 50),
            chart("by_type", "Bots vs humans by event type", 8, 50),
        ],
        [
            chart("reason", "Why NiFi dropped records", 4, 44),
            chart("kd", "Kept vs dropped records", 8, 44),
        ],
    ]
    metadata = {
        "refresh_frequency": 10,
        "color_scheme": PALETTE,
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