"""
transforms.py - the Spark logic (parse JSON + aggregations).

Each function takes a DataFrame and returns a new DataFrame.
They do not know if the data is streaming or not, so we can also test them
with normal data (see tests/test_transforms.py).
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

import config

# ---------------------------------------------------------------------------
# Explicit schemas (we never let Spark guess the JSON structure)
# ---------------------------------------------------------------------------
# Message that NiFi publishes for a KEPT event
KEPT_SCHEMA = T.StructType([
    T.StructField("event_id",   T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("repo",       T.StringType()),
    T.StructField("is_bot",     T.BooleanType()),
    T.StructField("is_star",    T.BooleanType()),
    T.StructField("created_at", T.StringType()),
])

# Message that NiFi publishes for a DROPPED event (no repo, no user = privacy)
DROPPED_SCHEMA = T.StructType([
    T.StructField("event_id",   T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("reason",     T.StringType()),   # duplicate / not_relevant
    T.StructField("created_at", T.StringType()),
])

TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ssX"   # example: 2026-12-03T10:15:30Z


def _add_event_time(df):
    """Create the 'event_time' column from created_at (fallback = Kafka time)."""
    return df.withColumn(
        "event_time",
        F.coalesce(F.to_timestamp("created_at", TIME_FORMAT), F.col("kafka_time")),
    )


# ---------------------------------------------------------------------------
# Step 1: parse the JSON messages
# ---------------------------------------------------------------------------
def parse_kept(raw):
    """Kafka rows (value=bytes) -> clean columns for the kept events."""
    df = (
        raw.select(F.col("value").cast("string").alias("json"),
                   F.col("timestamp").alias("kafka_time"))
           .select(F.from_json("json", KEPT_SCHEMA).alias("e"), "kafka_time")
           .select("e.*", "kafka_time")
           .where(F.col("event_id").isNotNull())            # ignore broken messages
    )
    df = _add_event_time(df)
    # Easy label for the charts: Bot or Human (null counts as Human)
    df = df.withColumn("actor_type", F.when(F.col("is_bot"), "Bot").otherwise("Human"))
    # Watermark: Spark waits up to N minutes for late events
    return df.withWatermark("event_time", f"{config.WATERMARK_MIN} minutes")


def parse_dropped(raw):
    """Kafka rows -> clean columns for the dropped events."""
    df = (
        raw.select(F.col("value").cast("string").alias("json"),
                   F.col("timestamp").alias("kafka_time"))
           .select(F.from_json("json", DROPPED_SCHEMA).alias("e"), "kafka_time")
           .select("e.*", "kafka_time")
           .where(F.col("event_id").isNotNull())
    )
    df = _add_event_time(df)
    return df.withWatermark("event_time", f"{config.WATERMARK_MIN} minutes")


# ---------------------------------------------------------------------------
# Step 2: the aggregations
# ---------------------------------------------------------------------------
def star_counts(events):
    """Stars (WatchEvent) per repository in a SLIDING window (e.g. 60 min, moves every 1 min)."""
    window = F.window("event_time",
                      f"{config.STAR_WINDOW_MIN} minutes",
                      f"{config.STAR_SLIDE_MIN} minutes")
    return (
        events.where(F.col("is_star"))
              .groupBy(window, "repo")
              .agg(F.count("*").alias("star_count"))
              .select(F.col("window.start").alias("window_start"),
                      F.col("window.end").alias("window_end"),
                      "repo", "star_count")
    )


def star_totals(events):
    """Stars per repository since the start of the job (no window) = all-time leaderboard."""
    return (
        events.where(F.col("is_star"))
              .groupBy("repo")
              .agg(F.count("*").alias("star_count"))
    )


def repo_activity(events):
    """All kept events per repository since the start (no window) = 'hot repos'."""
    return (
        events.groupBy("repo")
              .agg(F.count("*").alias("events"),
                   F.sum(F.when(F.col("is_bot"), 1).otherwise(0)).alias("bot_events"))
              .select("repo", "events", "bot_events",
                      (F.col("events") - F.col("bot_events")).alias("human_events"))
    )


def bot_share(events):
    """Bot share of ALL kept events per window (tumbling window, e.g. 1 minute)."""
    window = F.window("event_time", f"{config.BOT_WINDOW_MIN} minutes")
    return (
        events.groupBy(window)
              .agg(F.count("*").alias("total_events"),
                   F.sum(F.when(F.col("is_bot"), 1).otherwise(0)).alias("bot_events"))
              .select(F.col("window.start").alias("window_start"),
                      F.col("window.end").alias("window_end"),
                      F.date_format("window.start", "HH:mm").alias("window_label"),
                      "total_events",
                      "bot_events",
                      (F.col("total_events") - F.col("bot_events")).alias("human_events"),
                      F.round(F.col("bot_events") * 100 / F.col("total_events"), 2)
                       .alias("bot_share_pct"))
    )


def event_mix(events):
    """How many events of each type, split by Bot / Human (tumbling window, e.g. 5 min)."""
    window = F.window("event_time", f"{config.MIX_WINDOW_MIN} minutes")
    return (
        events.groupBy(window, "event_type", "actor_type")
              .agg(F.count("*").alias("events"))
              .select(F.col("window.start").alias("window_start"),
                      "event_type", "actor_type", "events")
    )


def dropped_counts(dropped):
    """How many events NiFi dropped per window and per reason."""
    window = F.window("event_time", f"{config.BOT_WINDOW_MIN} minutes")
    return (
        dropped.groupBy(window, "reason")
               .agg(F.count("*").alias("dropped_events"))
               .select(F.col("window.start").alias("window_start"),
                       F.date_format("window.start", "HH:mm").alias("window_label"),
                       "reason", "dropped_events")
    )