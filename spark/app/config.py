"""
config.py - all the settings of the Spark job in ONE place.

The values come from environment variables (see the .env file in the project root).
If a variable is missing, the default after the comma is used.
"""
import os

# ---------- Kafka ----------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")   # broker address (inside Docker)
KEPT_TOPIC      = os.getenv("KAFKA_TOPIC", "github-stars")      # records NiFi KEPT
DROPPED_TOPIC   = os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped")  # records NiFi DROPPED (counts only)

# "earliest" = replay the whole topic, "latest" = only new data
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")

# ---------- Stream length settings (window sizes, in minutes) ----------
# GitHub's public feed only contains ~2 stars per 100 events, so a 10 minute window
# almost always shows ONE repo. A 60 minute sliding window gives a real leaderboard.
STAR_WINDOW_MIN  = int(os.getenv("STAR_WINDOW_MIN", "60"))   # sliding window length for stars
STAR_SLIDE_MIN   = int(os.getenv("STAR_SLIDE_MIN", "1"))     # how often the sliding window moves
BOT_WINDOW_MIN   = int(os.getenv("BOT_WINDOW_MIN", "1"))     # window for the bot share
MIX_WINDOW_MIN   = int(os.getenv("MIX_WINDOW_MIN", "5"))     # window for event types
WATERMARK_MIN    = int(os.getenv("WATERMARK_MIN", "10"))     # how late data may arrive
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")  # how often Spark runs a micro-batch
REPORT_INTERVAL_SEC = int(os.getenv("REPORT_INTERVAL_SEC", "20"))  # how often the console report is printed

# ---------- Folders ----------
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")  # Spark remembers its progress here
OUTPUT_DIR     = os.getenv("OUTPUT_DIR", "/data/output")      # CSV snapshots + console log

# ---------- Spark Thrift Server (this is how Superset connects to Spark) ----------
THRIFT_PORT = os.getenv("THRIFT_PORT", "10000")