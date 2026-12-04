"""
stream_job.py - the main Spark job.

What it does:
  1. Reads the two Kafka topics that NiFi fills.
  2. Counts stars, bots and dropped records (the logic is in transforms.py).
  3. Prints ONE organised live report in the console (all tables, fixed order,
     refreshed every REPORT_INTERVAL_SEC seconds). No Spark log noise.
  4. Saves every result as a "global temp view" (a table in Spark memory).
  5. Starts the Spark Thrift Server inside this job, so Superset can
     run SQL directly on those views. No database is needed.
  6. Saves small CSV files in the output folder.

Result tables
  star_rush       stars per repo per sliding window
  top_repos       Top 10 of the LATEST sliding window
  top_repos_all   Top 10 stars since the job started (never empty once a star arrives)
  hot_repos       Top 10 most ACTIVE repos (all kept events, bot/human split)
  bot_share       per minute bot share
  event_mix       event types, bot/human
  dropped_events  records NiFi dropped
"""

import csv
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

import config
import transforms

# Box-drawing characters need UTF-8 (the Docker console may default to ASCII)
try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:  # very old Python: ignore, tables still work in most terminals
    pass

# ---------------------------------------------------------------------------
# 1. Create the Spark session
# ---------------------------------------------------------------------------
spark = (
    SparkSession.builder.appName("GitHubStarRush")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")  # small data, so few partitions
    .config("spark.sql.ansi.enabled", "false")  # Spark 4 is strict by default
    .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
    .config(
        "spark.hadoop.javax.jdo.option.ConnectionURL",
        "jdbc:derby:;databaseName=/tmp/metastore_db;create=true",
    )
    # Thrift Server settings: port 10000, open to other containers, no login
    .config("spark.hadoop.hive.server2.thrift.port", config.THRIFT_PORT)
    .config("spark.hadoop.hive.server2.thrift.bind.host", "0.0.0.0")
    .config("spark.hadoop.hive.server2.authentication", "NOSASL")
    .enableHiveSupport()
    .getOrCreate()
)
# Only show errors, so the console contains our tables and not Spark noise
spark.sparkContext.setLogLevel("ERROR")

MAX_ROWS = 10
BAR_WIDTH = 20
REPO_WIDTH = 42


# ---------------------------------------------------------------------------
# 2. Console report (all the formatting lives here)
# ---------------------------------------------------------------------------
# The streaming queries run in parallel threads. Each one only stores its latest
# result in STATE. ONE reporter thread prints everything together, in a fixed order.
STATE = {}
KPI = {}
LOCK = threading.Lock()
VERSION = [0]
REPORT_NO = [0]


def publish(section, **data):
    """Store the latest rows of one section (called by the micro-batch handlers)."""
    with LOCK:
        STATE[section] = data
        VERSION[0] += 1


def set_kpi(**values):
    """Store numbers for the overview line."""
    with LOCK:
        KPI.update(values)
        VERSION[0] += 1


def cell(value):
    """Turn one value into short text for the console table."""
    if isinstance(value, datetime):
        return value.strftime("%H:%M")
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.1f}"
    text = str(value)
    if len(text) > REPO_WIDTH:  # long repository names
        text = text[: REPO_WIDTH - 1] + "…"
    return text


def make_bar(value, maximum):
    """A small text bar, for example ████████░░░░░░░░░░░░"""
    if not maximum or not value:
        return "░" * BAR_WIDTH
    filled = max(1, round(BAR_WIDTH * value / maximum))
    return "█" * filled + "░" * (BAR_WIDTH - filled)


def now_utc():
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def pct(part, whole):
    return round(part * 100 / whole, 1) if whole else 0.0


def build_table(title, columns, rows, footer=None, subtitle=None,
                bar_col=None, bar_max=None):
    """
    Return one boxed table as a list of text lines.

    columns  = list of column names     rows = list of lists
    bar_col  = name of a numeric column that also gets a small bar chart
    bar_max  = value that fills the whole bar (default: biggest value)
    """
    cols = list(columns)
    body = [[cell(v) for v in row] for row in rows]
    numeric = [
        bool(rows)
        and all(
            isinstance(r[i], (int, float)) and not isinstance(r[i], bool) for r in rows
        )
        for i in range(len(cols))
    ]

    if bar_col is not None:
        i = cols.index(bar_col)
        values = [r[i] for r in rows]
        top = bar_max if bar_max else (max(values) if values else 0)
        cols.append("")
        numeric.append(False)
        for line_cells, v in zip(body, values):
            line_cells.append(make_bar(v, top))

    heads = [c.upper().replace("_", " ") for c in cols]
    widths = [max([len(h)] + [len(r[i]) for r in body]) for i, h in enumerate(heads)]

    def border(left, mid, right):
        return left + mid.join("─" * (w + 2) for w in widths) + right

    def make_row(values):
        parts = [
            (v.rjust(w) if n else v.ljust(w))
            for v, w, n in zip(values, widths, numeric)
        ]
        return "│ " + " │ ".join(parts) + " │"

    inner = sum(w + 2 for w in widths) + len(widths) - 1
    out = [f"■ {title}"]
    if subtitle:
        out.append(f"  {subtitle}")
    out += [border("┌", "┬", "┐"), make_row(heads), border("├", "┼", "┤")]
    for r in body:
        out.append(make_row(r))
    if not body:
        out.append("│ " + "(no data yet)".ljust(inner - 2) + " │")
    out.append(border("└", "┴", "┘"))
    if footer:
        out.append("  Σ " + footer)
    return out


def build_box(lines, width):
    """A double-line title box around centred lines."""
    out = ["╔" + "═" * width + "╗"]
    for i, text in enumerate(lines):
        out.append("║" + text.center(width) + "║")
        if i == 0 and len(lines) > 1:
            out.append("╟" + "─" * width + "╢")
    out.append("╚" + "═" * width + "╝")
    return out


def print_banner():
    """Title printed once when the job starts."""
    lines = [
        "GITHUB STAR RUSH & BOT SHARE",
        "Spark Structured Streaming   |   Kafka -> Spark -> Thrift Server -> Superset",
        f"star window {config.STAR_WINDOW_MIN} min   |   bot window {config.BOT_WINDOW_MIN} min   |   "
        f"mix window {config.MIX_WINDOW_MIN} min   |   watermark {config.WATERMARK_MIN} min   |   "
        f"report every {config.REPORT_INTERVAL_SEC} s",
    ]
    width = max(len(x) for x in lines) + 6
    print("\n" + "\n".join(build_box(lines, width)), flush=True)


def build_report(number):
    """One complete report: overview + 6 tables in a fixed order."""
    with LOCK:
        state = {k: dict(v) for k, v in STATE.items()}
        kpi = dict(KPI)

    def rows_of(key):
        return state.get(key, {}).get("rows", [])

    def footer_of(key):
        return state.get(key, {}).get("footer")

    kept = kpi.get("kept", 0)
    bots = kpi.get("bots", 0)
    overview = [[
        kept,
        kpi.get("dropped", 0),
        kpi.get("stars", 0),
        kpi.get("repos", 0),
        bots,
        kpi.get("humans", 0),
        pct(bots, kept),
    ]]

    sections = [
        build_table(
            "OVERVIEW  |  totals since the job started",
            ["kept", "dropped", "stars", "repos_seen", "bots", "humans", "bot_share_%"],
            overview,
        ),
        build_table(
            f"1/6  STAR RUSH  |  top 10 repos  |  last {config.STAR_WINDOW_MIN} min",
            ["rank", "repo", "stars"], rows_of("top_window"),
            footer=footer_of("top_window"), bar_col="stars",
        ),
        build_table(
            "2/6  STAR LEADERBOARD  |  top 10 repos  |  all time since start",
            ["rank", "repo", "stars"], rows_of("top_all"),
            footer=footer_of("top_all"), bar_col="stars",
        ),
        build_table(
            "3/6  HOT REPOSITORIES  |  top 10 by activity  |  all time since start",
            ["rank", "repo", "events", "bot_events", "human_events", "bot_%"],
            rows_of("hot"), footer=footer_of("hot"), bar_col="events",
        ),
        build_table(
            f"4/6  BOT SHARE PER MINUTE  |  last {MAX_ROWS} minutes",
            ["minute", "total", "bots", "humans", "bot_share_%"],
            rows_of("bot_share"), footer=footer_of("bot_share"),
            bar_col="bot_share_%", bar_max=100,
        ),
        build_table(
            "5/6  EVENT TYPES  |  humans vs bots",
            ["event_type", "humans", "bots", "total", "bot_%"],
            rows_of("mix"), footer=footer_of("mix"), bar_col="total",
        ),
        build_table(
            "6/6  DATA QUALITY  |  records dropped by NiFi",
            ["reason", "records", "share_%"],
            rows_of("dropped"), footer=footer_of("dropped"), bar_col="records",
        ),
    ]

    body = []
    for block in sections:
        body += block + [""]
    width = max(len(line) for line in body)
    width = max(width, 90) - 2
    head = build_box(
        [f"LIVE REPORT  #{number}",
         f"updated {now_utc()} UTC   |   refresh every {config.REPORT_INTERVAL_SEC} s"],
        width,
    )
    return "\n".join([""] + head + [""] + body)


def report_loop():
    """Print one complete report every REPORT_INTERVAL_SEC seconds (only if data changed)."""
    last_version = -1
    last_print = time.time()  # first report after one interval, so all tables are filled
    while True:
        time.sleep(1)
        with LOCK:
            version = VERSION[0]
        if version != last_version and time.time() - last_print >= config.REPORT_INTERVAL_SEC:
            REPORT_NO[0] += 1
            print(build_report(REPORT_NO[0]), flush=True)
            last_version = version
            last_print = time.time()


def pick(rows, names):
    """Take only the wanted columns from a list of Spark rows."""
    return [[r[name] for name in names] for r in rows]


# ---------------------------------------------------------------------------
# 3. Spark helpers
# ---------------------------------------------------------------------------
def save_view(batch_df, view_name):
    """
    Save the result of one micro-batch as a global temp view.
    Superset reads it with:  SELECT * FROM global_temp.<view_name>
    The data is small, so we collect() it and return it as a Python list.
    """
    rows = batch_df.collect()
    spark.createDataFrame(rows, batch_df.schema).createOrReplaceGlobalTempView(
        view_name
    )
    return rows


def save_csv(file_name, columns, rows):
    """Write a table (list of Spark rows) into the output folder as a CSV file."""
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    with open(os.path.join(config.OUTPUT_DIR, file_name), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([row[c] for c in columns])


def write_csv_rows(file_name, columns, rows):
    """Write plain python rows (lists) into the output folder as a CSV file."""
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    with open(os.path.join(config.OUTPUT_DIR, file_name), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)


def publish_top(view_name, rows):
    """Publish a 'rank, repo, star_count' table (Top 10) as a global temp view."""
    spark.createDataFrame(
        rows, "rank INT, repo STRING, star_count LONG"
    ).createOrReplaceGlobalTempView(view_name)


# ---------------------------------------------------------------------------
# 4. What to do with each micro-batch (one function per result table).
#    They save the view + CSV and hand the rows to the console report.
# ---------------------------------------------------------------------------
def handle_stars(batch_df, batch_id):
    rows = save_view(batch_df, "star_rush")
    if not rows:
        return  # no stars yet

    # The latest sliding window that ends right after the newest star
    newest_start = max(r["window_start"] for r in rows)
    wanted_end = newest_start + timedelta(minutes=config.STAR_SLIDE_MIN)
    latest = [r for r in rows if r["window_end"] == wanted_end]
    latest.sort(key=lambda r: (-r["star_count"], r["repo"]))

    # Add a rank number (1, 2, 3 ...) and publish the Top 10 table
    top = [(i + 1, r["repo"], r["star_count"]) for i, r in enumerate(latest[:10])]
    publish_top("top_repos", top)
    write_csv_rows("top_repos.csv", ["rank", "repo", "star_count"], top)
    publish(
        "top_window",
        rows=[list(t) for t in top],
        footer=f"stars in window = {sum(r['star_count'] for r in latest):,}",
    )


def handle_star_totals(batch_df, batch_id):
    """Top 10 stars since the job started. It only grows, so it is never empty."""
    rows = batch_df.collect()
    rows.sort(key=lambda r: (-r["star_count"], r["repo"]))
    top = [(i + 1, r["repo"], r["star_count"]) for i, r in enumerate(rows[:10])]
    publish_top("top_repos_all", top)
    write_csv_rows("top_repos_all.csv", ["rank", "repo", "star_count"], top)

    total = sum(r["star_count"] for r in rows)
    set_kpi(stars=total)
    publish(
        "top_all",
        rows=[list(t) for t in top],
        footer=f"total stars = {total:,}   |   repos with stars = {len(rows):,}",
    )


def handle_repo_activity(batch_df, batch_id):
    """Top 10 most active repos (all kept events) with the bot / human split."""
    rows = batch_df.collect()
    rows.sort(key=lambda r: (-r["events"], r["repo"]))
    top = [
        (i + 1, r["repo"], r["events"], r["bot_events"], r["human_events"])
        for i, r in enumerate(rows[:10])
    ]
    spark.createDataFrame(
        top,
        "rank INT, repo STRING, events LONG, bot_events LONG, human_events LONG",
    ).createOrReplaceGlobalTempView("hot_repos")

    # Total number of different repos seen (for the KPI card)
    spark.createDataFrame(
        [(len(rows),)], "repos_seen LONG"
    ).createOrReplaceGlobalTempView("repo_count")

    write_csv_rows(
        "hot_repos.csv",
        ["rank", "repo", "events", "bot_events", "human_events"],
        top,
    )
    set_kpi(repos=len(rows))
    publish(
        "hot",
        rows=[list(t) + [pct(t[3], t[2])] for t in top],
        footer=f"different repos seen = {len(rows):,}",
    )


def handle_bot_share(batch_df, batch_id):
    rows = sorted(save_view(batch_df, "bot_share"), key=lambda r: r["window_start"])
    save_csv("bot_share.csv", batch_df.columns, rows)

    total = sum(r["total_events"] for r in rows)
    bots = sum(r["bot_events"] for r in rows)
    names = ["window_label", "total_events", "bot_events", "human_events", "bot_share_pct"]
    set_kpi(kept=total, bots=bots, humans=total - bots)
    publish(
        "bot_share",
        rows=pick(rows[-MAX_ROWS:], names),
        footer=(
            f"kept = {total:,}   |   bots = {bots:,}   |   humans = {total - bots:,}   |   "
            f"bot share = {pct(bots, total)}%"
        ),
    )


def handle_event_mix(batch_df, batch_id):
    rows = save_view(batch_df, "event_mix")

    # Add up all windows: events per event type, split Human / Bot
    per_type = {}
    for r in rows:
        entry = per_type.setdefault(r["event_type"], {"Human": 0, "Bot": 0})
        entry[r["actor_type"]] = entry.get(r["actor_type"], 0) + r["events"]
    table = [
        [t, v["Human"], v["Bot"], v["Human"] + v["Bot"], pct(v["Bot"], v["Human"] + v["Bot"])]
        for t, v in per_type.items()
    ]
    table.sort(key=lambda row: (-row[3], row[0]))
    grand = sum(row[3] for row in table)
    publish(
        "mix",
        rows=table[:MAX_ROWS],
        footer=f"all events = {grand:,}   |   event types = {len(table)}",
    )


def handle_dropped(batch_df, batch_id):
    rows = save_view(batch_df, "dropped_events")

    # Add up all windows: dropped records per reason
    totals = {}
    for r in rows:
        totals[r["reason"]] = totals.get(r["reason"], 0) + r["dropped_events"]
    grand = sum(totals.values())
    table = sorted(
        ([reason, n, pct(n, grand)] for reason, n in totals.items()),
        key=lambda x: -x[1],
    )
    set_kpi(dropped=grand)
    publish("dropped", rows=table, footer=f"dropped total = {grand:,}")


# ---------------------------------------------------------------------------
# 5. Read from Kafka and start the queries
# ---------------------------------------------------------------------------
def read_topic(topic):
    """Open a streaming DataFrame on one Kafka topic."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", config.STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )


def start_query(result_df, name, handler):
    """
    Start one streaming query.
    - complete mode: Spark gives us the whole result table every time
      (the tables are small, and Superset wants the full table)
    - checkpointLocation: Spark saves its progress, so a restart continues
    """
    return (
        result_df.writeStream.queryName(name)
        .outputMode("complete")
        .foreachBatch(handler)
        .option("checkpointLocation", os.path.join(config.CHECKPOINT_DIR, name))
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start()
    )


# Empty tables, created first, so Superset can already see them at startup.
# The columns must match the real results.
EMPTY_VIEWS = {
    "star_rush": "window_start TIMESTAMP, window_end TIMESTAMP, repo STRING, star_count LONG",
    "top_repos": "rank INT, repo STRING, star_count LONG",
    "top_repos_all": "rank INT, repo STRING, star_count LONG",
    "hot_repos": "rank INT, repo STRING, events LONG, bot_events LONG, human_events LONG",
    "repo_count": "repos_seen LONG",
    "bot_share": "window_start TIMESTAMP, window_end TIMESTAMP, window_label STRING, "
    "total_events LONG, bot_events LONG, human_events LONG, bot_share_pct DOUBLE",
    "event_mix": "window_start TIMESTAMP, event_type STRING, actor_type STRING, events LONG",
    "dropped_events": "window_start TIMESTAMP, window_label STRING, reason STRING, "
    "dropped_events LONG",
}


def create_empty_views():
    for view_name, schema in EMPTY_VIEWS.items():
        spark.createDataFrame([], schema).createOrReplaceGlobalTempView(view_name)


def start_thrift_server():
    """Start the Spark Thrift Server inside this job (Superset connects to it)."""
    server_class = spark._jvm.org.apache.spark.sql.hive.thriftserver.HiveThriftServer2
    server_class.startWithContext(spark._jsparkSession.sqlContext())
    print(f"✔ Thrift Server started on port {config.THRIFT_PORT}", flush=True)


def main():
    print_banner()
    create_empty_views()
    start_thrift_server()

    # Read and parse the two Kafka topics
    kept = transforms.parse_kept(read_topic(config.KEPT_TOPIC))
    dropped = transforms.parse_dropped(read_topic(config.DROPPED_TOPIC))

    # One streaming query per result table
    start_query(transforms.star_counts(kept), "star_rush", handle_stars)
    start_query(transforms.star_totals(kept), "star_totals", handle_star_totals)
    start_query(transforms.repo_activity(kept), "repo_activity", handle_repo_activity)
    start_query(transforms.bot_share(kept), "bot_share", handle_bot_share)
    start_query(transforms.event_mix(kept), "event_mix", handle_event_mix)
    start_query(transforms.dropped_counts(dropped), "dropped_events", handle_dropped)

    threading.Thread(target=report_loop, daemon=True).start()
    print(
        f"✔ 6 streaming queries running. First report in {config.REPORT_INTERVAL_SEC} s ...",
        flush=True,
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()