"""
stream_job.py - the main Spark job.

What it does:
  1. Reads the two Kafka topics that NiFi fills.
  2. Counts stars, bots and dropped records (the logic is in transforms.py).
  3. Prints clean tables in the console.
  4. Saves every result as a "global temp view" (a table in Spark memory).
  5. Starts the Spark Thrift Server inside this job, so Superset can
     run SQL directly on those views. No database is needed.
  6. Saves small CSV files in the output folder.
"""

import csv
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession

import config
import transforms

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

# How many rows a console table shows at most
MAX_ROWS = 10


# ---------------------------------------------------------------------------
# 2. Helper functions
# ---------------------------------------------------------------------------
def cell(value):
    """Turn one value into short text for the console table."""
    if isinstance(value, datetime):
        return value.strftime("%H:%M")
    if isinstance(value, float):
        return f"{value:.1f}"
    return str(value)


def print_table(title, batch_id, columns, rows, footer=None):
    """
    Print one clean table. We build the whole text first and print it once,
    so tables of different queries never get mixed.
    columns = list of names, rows = list of lists
    """
    text_rows = [[cell(v) for v in row] for row in rows]

    # The width of each column = the longest text in it
    widths = [len(name) for name in columns]
    for row in text_rows:
        for i, text in enumerate(row):
            widths[i] = max(widths[i], len(text))

    line = "+" + "+".join("-" * (w + 2) for w in widths) + "+"

    def make_row(values):
        return "| " + " | ".join(v.ljust(w) for v, w in zip(values, widths)) + " |"

    out = ["", f"{title}   (micro-batch {batch_id})", line, make_row(columns), line]
    for row in text_rows:
        out.append(make_row(row))
    if not text_rows:
        out.append(make_row(["(no data yet)"] + [""] * (len(columns) - 1)))
    out.append(line)
    if footer:
        out.append(footer)
    print("\n".join(out), flush=True)


def pick(rows, names):
    """Take only the wanted columns from a list of Spark rows."""
    return [[r[name] for name in names] for r in rows]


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
    """Write a table into the output folder as a CSV file."""
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    with open(os.path.join(config.OUTPUT_DIR, file_name), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([row[c] for c in columns])


# ---------------------------------------------------------------------------
# 3. What to do with each micro-batch (one function per result table)
# ---------------------------------------------------------------------------
def handle_stars(batch_df, batch_id):
    rows = save_view(batch_df, "star_rush")
    if not rows:
        return  # no stars yet

    # The latest 10-minute window that ends right after the newest star
    newest_start = max(r["window_start"] for r in rows)
    wanted_end = newest_start + timedelta(minutes=config.STAR_SLIDE_MIN)
    latest = [r for r in rows if r["window_end"] == wanted_end]
    latest.sort(key=lambda r: (-r["star_count"], r["repo"]))

    # Add a rank number (1, 2, 3 ...) and publish the Top 10 table
    top = [(i + 1, r["repo"], r["star_count"]) for i, r in enumerate(latest[:10])]
    spark.createDataFrame(
        top, "rank INT, repo STRING, star_count LONG"
    ).createOrReplaceGlobalTempView("top_repos")

    columns = ["rank", "repo", "star_count"]
    print_table(
        f"TOP 10 REPOS BY STARS (last {config.STAR_WINDOW_MIN} min)",
        batch_id,
        columns,
        top,
    )
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    with open(os.path.join(config.OUTPUT_DIR, "top_repos.csv"), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(top)


def handle_bot_share(batch_df, batch_id):
    rows = sorted(save_view(batch_df, "bot_share"), key=lambda r: r["window_start"])
    save_csv("bot_share.csv", batch_df.columns, rows)

    total = sum(r["total_events"] for r in rows)
    bots = sum(r["bot_events"] for r in rows)
    share = round(bots * 100 / total, 1) if total else 0
    footer = f"TOTAL  kept={total}  bots={bots}  humans={total - bots}  bot share={share}%"

    names = ["window_label", "total_events", "bot_events", "human_events", "bot_share_pct"]
    print_table(
        f"BOT SHARE PER MINUTE (last {MAX_ROWS} windows)",
        batch_id,
        names,
        pick(rows[-MAX_ROWS:], names),
        footer,
    )


def handle_event_mix(batch_df, batch_id):
    rows = save_view(batch_df, "event_mix")

    # Add up all windows: events per (event type, Bot/Human)
    totals = {}
    for r in rows:
        key = (r["event_type"], r["actor_type"])
        totals[key] = totals.get(key, 0) + r["events"]
    table = [[t, a, n] for (t, a), n in totals.items()]
    table.sort(key=lambda row: (-row[2], row[0], row[1]))

    print_table(
        "EVENT TYPES (Bot vs Human)",
        batch_id,
        ["event_type", "actor_type", "events"],
        table[:MAX_ROWS],
    )


def handle_dropped(batch_df, batch_id):
    rows = save_view(batch_df, "dropped_events")

    # Add up all windows: dropped records per reason
    totals = {}
    for r in rows:
        totals[r["reason"]] = totals.get(r["reason"], 0) + r["dropped_events"]
    table = sorted(([reason, n] for reason, n in totals.items()), key=lambda x: -x[1])
    footer = f"TOTAL dropped={sum(totals.values())}"

    print_table(
        "RECORDS DROPPED BY NIFI",
        batch_id,
        ["reason", "dropped_events"],
        table,
        footer,
    )


# ---------------------------------------------------------------------------
# 4. Read from Kafka and start the queries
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
    print(f"Thrift Server started on port {config.THRIFT_PORT}", flush=True)


def main():
    create_empty_views()
    start_thrift_server()

    # Read and parse the two Kafka topics
    kept = transforms.parse_kept(read_topic(config.KEPT_TOPIC))
    dropped = transforms.parse_dropped(read_topic(config.DROPPED_TOPIC))

    # One streaming query per result table
    start_query(transforms.star_counts(kept), "star_rush", handle_stars)
    start_query(transforms.bot_share(kept), "bot_share", handle_bot_share)
    start_query(transforms.event_mix(kept), "event_mix", handle_event_mix)
    start_query(transforms.dropped_counts(dropped), "dropped_events", handle_dropped)

    print("All streaming queries started. Waiting for data from Kafka ...", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()