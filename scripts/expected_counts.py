"""
expected_counts.py - computes the numbers we EXPECT, from a saved GitHub events file.

It repeats the NiFi rules in plain Python, so we can compare:
   expected numbers  <->  Kafka topics  <->  Spark / Superset numbers

Use:   python3 scripts/expected_counts.py data/input/my_saved_events.json
"""
import json
import sys

# Same allow-list as EVENT_ALLOWLIST in the .env file (our own filter rule)
ALLOWED_TYPES = ["WatchEvent", "PushEvent", "PullRequestEvent", "IssuesEvent",
                 "IssueCommentEvent", "ForkEvent", "CreateEvent", "PullRequestReviewEvent"]


def apply_nifi_rules(events):
    """Return (kept_messages, dropped_messages) exactly like the NiFi flow does."""
    seen_ids = set()
    kept, dropped = [], []
    for e in events:
        event_id = str(e.get("id", ""))
        event_type = e.get("type", "")
        repo = (e.get("repo") or {}).get("name", "")
        login = (e.get("actor") or {}).get("login", "")
        created_at = e.get("created_at", "")

        # Rule 1: skip events we already saw (DetectDuplicate)
        if event_id in seen_ids:
            dropped.append({"event_id": event_id, "event_type": event_type,
                            "reason": "duplicate", "created_at": created_at})
            continue
        seen_ids.add(event_id)

        # Rule 2 (ours): keep only the allowed event types that have a repo name
        if event_type in ALLOWED_TYPES and repo != "":
            kept.append({"event_id": event_id, "event_type": event_type, "repo": repo,
                         "is_bot": login.endswith("[bot]"),     # the login itself is NOT kept
                         "is_star": event_type == "WatchEvent",
                         "created_at": created_at})
        else:
            dropped.append({"event_id": event_id, "event_type": event_type,
                            "reason": "not_relevant", "created_at": created_at})
    return kept, dropped


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "tests/fixtures/sample_events.json"
    events = json.load(open(path))
    kept, dropped = apply_nifi_rules(events)
    stars = [k for k in kept if k["is_star"]]
    bots = [k for k in kept if k["is_bot"]]
    print(f"File                : {path}")
    print(f"Records read        : {len(events)}")
    print(f"KEPT  (-> {'github-stars'})  : {len(kept)}")
    print(f"DROPPED (-> github-dropped) : {len(dropped)}")
    print(f"   duplicates       : {len([d for d in dropped if d['reason'] == 'duplicate'])}")
    print(f"   not relevant     : {len([d for d in dropped if d['reason'] == 'not_relevant'])}")
    print(f"Stars (WatchEvent)  : {len(stars)}")
    print(f"Bot events          : {len(bots)}")
    if kept:
        print(f"Bot share           : {round(100 * len(bots) / len(kept), 2)} %")
