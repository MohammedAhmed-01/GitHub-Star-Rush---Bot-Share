"""
test_transforms.py - checks the Spark logic WITHOUT Kafka.

Steps:
  1. take the test file and apply the NiFi rules (scripts/expected_counts.py)
  2. send the result through our Spark functions as a normal DataFrame
  3. compare the Spark numbers with the expected numbers

Run inside Docker:
  docker compose exec spark /opt/spark/bin/spark-submit /opt/tests/test_transforms.py
Run on your PC (needs Java 17 or 21):
  pip install pyspark==4.1.2 && python3 tests/test_transforms.py
"""
import json
import os
import sys

# Make our own modules importable (works on the PC and inside Docker)
here = os.path.dirname(os.path.abspath(__file__))
for folder in [os.path.join(here, "..", "spark", "app"), "/opt/app",
               os.path.join(here, "..", "scripts"), "/opt/scripts"]:
    sys.path.append(folder)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import transforms
from expected_counts import apply_nifi_rules

spark = (SparkSession.builder.master("local[2]").appName("test")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.ansi.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Expected numbers (plain Python)
events = json.load(open(os.path.join(here, "fixtures", "sample_events.json")))
kept, dropped = apply_nifi_rules(events)


# 2. Pretend these JSON lines came from Kafka (columns: value, timestamp)
def fake_kafka(messages):
    rows = [(json.dumps(m), None) for m in messages]
    return spark.createDataFrame(rows, "value STRING, timestamp TIMESTAMP")


kept_df = transforms.parse_kept(fake_kafka(kept))
dropped_df = transforms.parse_dropped(fake_kafka(dropped))

# 3. Run our Spark functions
bot = transforms.bot_share(kept_df).orderBy("window_start")
stars = transforms.star_counts(kept_df)
mix = transforms.event_mix(kept_df)
drop = transforms.dropped_counts(dropped_df)

bot.show(truncate=False)
stars.orderBy("window_start", F.desc("star_count")).show(50, truncate=False)

# 4. Compare Spark numbers with expected numbers
total = bot.agg(F.sum("total_events")).first()[0]
bots = bot.agg(F.sum("bot_events")).first()[0]
star_events = mix.where("event_type = 'WatchEvent'").agg(F.sum("events")).first()[0]
dropped_total = drop.agg(F.sum("dropped_events")).first()[0]
best_repo = stars.groupBy("repo").agg(F.max("star_count").alias("m")).orderBy(F.desc("m")).first()

checks = [
    ("kept events",        total,             len(kept)),
    ("bot events",         bots,              len([k for k in kept if k["is_bot"]])),
    ("stars (event mix)",  star_events,       len([k for k in kept if k["is_star"]])),
    ("dropped events",     dropped_total,     len(dropped)),
    ("top repo in 10 min", best_repo["repo"], "demo-org/rocket-ui"),
]
ok = True
for name, got, want in checks:
    status = "OK  " if got == want else "FAIL"
    ok = ok and got == want
    print(f"[{status}] {name:20s} spark={got}  expected={want}")

spark.stop()
sys.exit(0 if ok else 1)