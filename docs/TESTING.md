# Testing (6 tests from the checklist) + fallback

Take **one screenshot or log per test**. Numbers below are for the known test file
`tests/fixtures/sample_events.json` (23 records). It is a small hand-made file in the GitHub events format,
used only for the exact-count tests. For the real fallback, record real data (section at the end).

Expected numbers for the fixture (also printed by `python3 scripts/expected_counts.py`):

| Records read | Kept | Dropped | of which duplicates | of which not relevant | Stars | Bot events | Bot share |
|---|---|---|---|---|---|---|---|
| 23 | 18 | 5 | 2 | 3 | 8 | 3 | 16.7 % |

## Preparation for the exact-count tests (fresh stack, only the saved file as source)

```bash
sh scripts/reset.sh                      # clean start
sed -i 's/^LIVE_SOURCE=.*/LIVE_SOURCE=off/' .env     # (Windows: edit .env by hand)
docker compose up -d --build
docker compose logs nifi-deployer        # wait for "LIVE_SOURCE=off ..."
cp tests/fixtures/sample_events.json data/input/     # NiFi reads it within 10 seconds
```

## 1. Source test
Live mode (`LIVE_SOURCE=on`): in NiFi, processor **1. Poll GitHub events** -> the connection after it shows
queued/`Out` counts; right click -> **View data provenance** -> open an event -> **Content** shows the GitHub JSON.
With the fixture: processor **1b. Read saved file** shows `Out 1` (one file), and **2. Split events** shows 23 FlowFiles out.

## 2. Filter test
NiFi, processor **6. Filter events** - the outgoing connections show:
`star` = 8, `activity` = 10, `unmatched` = 3. Processor **4. Skip duplicate events**: `duplicate` = 2.
Open provenance of one `unmatched` FlowFile to show that it is a `GollumEvent`/`MemberEvent`/`ReleaseEvent`.
(Matching records: 18 = 8 + 10. Non-matching: 3 + 2 duplicates = 5.)

## 3. Kafka test
```bash
sh scripts/check_kafka.sh github-stars 18      # prints exactly 18 JSON messages, then the offsets
sh scripts/check_kafka.sh github-dropped 5     # prints exactly 5 messages
```
The offsets of the 3 `github-stars` partitions add up to 18. Also visible in Kafka UI: http://localhost:8081.

## 4. End-to-end test
Spark console (`docker compose logs spark`, or `data/output/spark_console.log`) and the Superset dashboard must show:

| Card | Expected |
|------|----------|
| Records kept | 18 |
| Records dropped | 5 |
| Stars seen | 8 |
| Bot events / Human events | 3 / 15 |
| Bot share (%) | 16.7 |
| Star leaderboard (top 10 in the last 10 min) | `demo-org/rocket-ui` 4, `demo-org/data-tools` 3, `demo-org/tiny-lib` 1 |

Spark logic alone (no Docker data): `docker compose exec spark python3 /opt/tests/test_transforms.py` -> all lines `[OK]`.

## 5. Restart test
```bash
docker compose restart nifi spark
```
- **Spark** continues from `checkpoints/` (same query folders): no re-processing of finished batches, the
  cards still show 18 / 5 after the first new micro-batch. `startingOffsets=earliest` is only used the first time.
- **NiFi** keeps its flow and queued FlowFiles in the Docker volumes. Its duplicate cache is **in memory** and is empty after a restart, so in live mode
  an event that was already published can come again from the next GitHub poll -> **duplicates in Kafka are possible** (at-least-once delivery).
  Spark counts them as new events. Show this in the explanation; in the fixture test no duplicates appear because GetFile removed the file.

## 6. Back-pressure test
1. NiFi: right click the connection before **8. Publish to Kafka (kept)** -> **Configure** -> *Back Pressure Object Threshold* = `5`.
2. Right click processor **8. Publish to Kafka (kept)** -> **Stop**.
3. Copy the fixture again with new event ids, or switch the live source on, and wait.
4. Screenshot: the connection turns red and shows a full progress bar; the upstream connection (before 7) fills up too; NiFi stops
   scheduling the upstream processors, nothing is lost. Start the processor again and the queues drain.

---

## Fallback (no internet or API changes)

```bash
sh scripts/save_fallback.sh 3          # saves 3 REAL responses into data/recorded/ (2 minutes apart)
# Demo later without internet:
sed -i 's/^LIVE_SOURCE=.*/LIVE_SOURCE=off/' .env
docker compose up -d
cp data/recorded/*.json data/input/    # NiFi GetFile reads them; everything after it is unchanged
```
The fallback only replaces the live call. Split, filter, Kafka, Spark and Superset stay the same.
Compare with the real numbers: `python3 scripts/expected_counts.py data/recorded/<file>.json`
