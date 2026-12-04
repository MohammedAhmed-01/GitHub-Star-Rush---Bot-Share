"""
stream_job.py - the main Spark Structured Streaming job.

What it does:
  1. Reads two Kafka topics (kept events + dropped events) that NiFi fills.
  2. Parses the JSON with an explicit schema and runs the aggregations.
  3. Prints readable tables in the console.
  4. Saves each result as a Spark "global temp view" (like a table in memory).
  5. Starts the Spark Thrift Server inside THIS same application,
     so Superset can run SQL on those views directly. No database needed!
  6. Saves small CSV snapshots in the Output folder.

Run it with (the docker-compose file already does this for you):
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 stream_job.py
"""
import csv
import os
from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
import transforms

# ---------------------------------------------------------------------------
# 1. Create the Spark session (local mode, Hive support is needed for Thrift)
# ---------------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("GitHubStarRush")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")          # small data -> few partitions
    .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
    .config("spark.hadoop.javax.jdo.option.ConnectionURL",
            "jdbc:derby:;databaseName=/tmp/metastore_db;create=true")
    # Thrift Server settings: port 10000, open to other containers, no login
    .config("spark.hadoop.hive.server2.thrift.port", config.THRIFT_PORT)
    .config("spark.hadoop.hive.server2.thrift.bind.host", "0.0.0.0")
    .config("spark.hadoop.hive.server2.authentication", "NOSASL")
    .config("spark.hadoop.hive.server2.logging.operation.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.ansi.enabled", "false")            # Spark 4 is strict by default; keep the forgiving behaviour# less noise in logs
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------------------
# 2. Small helper functions
# ---------------------------------------------------------------------------
def publish_view(batch_df, view_name):
    """
    Save the result of one micro-batch as a global temp view.
    Superset reads it with:  SELECT * FROM global_temp.<view_name>
    We collect() first because the data is small, so the view stays stable.
    """
    rows = batch_df.collect()
    fixed_df = spark.createDataFrame(rows, batch_df.schema)
    fixed_df.createOrReplaceGlobalTempView(view_name)
    return fixed_df


def print_table(title, batch_id, df, order_col, limit=10):
    """Print a readable table in the console."""
    print("\n" + "=" * 70)
    print(f"  {title}   (micro-batch {batch_id})")
    print("=" * 70)
    df.orderBy(F.desc(order_col)).show(limit, truncate=False)


def save_csv(df, file_name):
    """Write the table into the Output folder as a CSV file."""
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    path = os.path.join(config.OUTPUT_DIR, file_name)
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        for row in df.collect():
            writer.writerow(list(row))


# ---------------------------------------------------------------------------
# 3. What to do with each micro-batch (one function per result table)
# ---------------------------------------------------------------------------
def handle_stars(batch_df, batch_id):
    all_windows = publish_view(batch_df, "star_rush")

    # The newest star window that still contains the latest stars.
    newest_start = all_windows.agg(F.max("window_start")).first()[0]
    if newest_start is None:
        return                                   # no stars yet
    wanted_end = newest_start + timedelta(minutes=config.STAR_SLIDE_MIN)

    top_rows = (all_windows.where(F.col("window_end") == F.lit(wanted_end))
                .orderBy(F.desc("star_count")).limit(10).collect())

    # Add a rank number (1, 2, 3 ...) and publish the Top 10 table
    top_list = [(i + 1, r["repo"], r["star_count"]) for i, r in enumerate(top_rows)]
    top_df = spark.createDataFrame(top_list, "rank INT, repo STRING, star_count LONG")
    top_df.createOrReplaceGlobalTempView("top_repos")

    print("\n" + "=" * 70)
    print(f"  TOP 10 REPOS BY STARS (last {config.STAR_WINDOW_MIN} min)   (micro-batch {batch_id})")
    print("=" * 70)
    top_df.show(10, truncate=False)
    save_csv(top_df, "top_repos.csv")


def handle_bot_share(batch_df, batch_id):
    df = publish_view(batch_df, "bot_share")
    print_table("BOT SHARE PER WINDOW", batch_id, df, "window_start")
    save_csv(df.orderBy("window_start"), "bot_share.csv")


def handle_event_mix(batch_df, batch_id):
    df = publish_view(batch_df, "event_mix")
    print_table("EVENT TYPES (Bot vs Human)", batch_id, df, "events")


def handle_dropped(batch_df, batch_id):
    df = publish_view(batch_df, "dropped_events")
    print_table("RECORDS DROPPED BY NIFI", batch_id, df, "window_start")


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
    - complete mode: Spark gives us the whole result table each time
      (the tables are small, and Superset wants the full table)
    - checkpointLocation: Spark saves its progress, so a restart continues
    """
    return (
        result_df.writeStream
        .queryName(name)
        .outputMode("complete")
        .foreachBatch(handler)
        .option("checkpointLocation", os.path.join(config.CHECKPOINT_DIR, name))
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start()
    )


def create_empty_views():
    """Create empty tables first, so Superset can already see them at startup."""
    spark.createDataFrame([], "window_start TIMESTAMP, window_end TIMESTAMP, repo STRING, star_count LONG") \
         .createOrReplaceGlobalTempView("star_rush")
    spark.createDataFrame([], "rank INT, repo STRING, star_count LONG") \
         .createOrReplaceGlobalTempView("top_repos")
    spark.createDataFrame([], "window_start TIMESTAMP, window_end TIMESTAMP, window_label STRING, "
                              "total_events LONG, bot_events LONG, human_events LONG, bot_share_pct DOUBLE") \
         .createOrReplaceGlobalTempView("bot_share")
    spark.createDataFrame([], "window_start TIMESTAMP, event_type STRING, actor_type STRING, events LONG") \
         .createOrReplaceGlobalTempView("event_mix")
    spark.createDataFrame([], "window_start TIMESTAMP, window_label STRING, reason STRING, dropped_events LONG") \
         .createOrReplaceGlobalTempView("dropped_events")


def start_thrift_server():
    """Start the Spark Thrift Server inside this application (Superset connects to it)."""
    server_class = spark._jvm.org.apache.spark.sql.hive.thriftserver.HiveThriftServer2
    server_class.startWithContext(spark._jsparkSession.sqlContext())
    print(f"Thrift Server started on port {config.THRIFT_PORT}")


def main():
    create_empty_views()
    start_thrift_server()

    # Parse the two Kafka topics
    kept = transforms.parse_kept(read_topic(config.KEPT_TOPIC))
    dropped = transforms.parse_dropped(read_topic(config.DROPPED_TOPIC))

    # One streaming query per result table
    start_query(transforms.star_counts(kept),      "star_rush",      handle_stars)
    start_query(transforms.bot_share(kept),        "bot_share",      handle_bot_share)
    start_query(transforms.event_mix(kept),        "event_mix",      handle_event_mix)
    start_query(transforms.dropped_counts(dropped), "dropped_events", handle_dropped)

    print("All streaming queries started. Waiting for data from Kafka ...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
