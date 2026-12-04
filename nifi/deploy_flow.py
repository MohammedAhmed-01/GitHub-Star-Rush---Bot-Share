"""
deploy_flow.py - builds the whole NiFi flow automatically (no clicking needed).

It talks to NiFi's REST API and creates:
  * 2 controller services (the cache that DetectDuplicate needs)
  * 15 processors
  * the connections between them
Then it starts everything and saves a copy of the flow in nifi/flow-export/.

THE FLOW
  InvokeHTTP (live GitHub) --+--> UpdateAttribute (file name) -> PutFile  => data/recorded/*.json
                             |                                    (every live response is SAVED,
                             |                                     replay: cp data/recorded/*.json data/input/)
                             +
                             +--> SplitJson -> EvaluateJsonPath -> DetectDuplicate
  GetFile (saved fallback) --+                                       |        |
                                                           non-duplicate   duplicate
                                                                   |            |
                                                      UpdateAttribute      UpdateAttribute
                                                      (is_bot, is_star)    (reason=duplicate)
                                                                   |            |
                                                          RouteOnAttribute      |
                                                    star / activity | unmatched |
                                                         |          +--> UpdateAttribute (reason=not_relevant)
                                                   ReplaceText (kept JSON)      |
                                                         |               ReplaceText (dropped JSON) <--+
                                               PublishKafka github-stars        |
                                                                       PublishKafka github-dropped
"""

import os
import sys
import time

import requests

# ---------------------------------------------------------------------------
# Settings (they come from the .env file through docker-compose)
# ---------------------------------------------------------------------------
NIFI_API = os.getenv("NIFI_API", "http://nifi:8080/nifi-api")
KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
KEPT_TOPIC = os.getenv("KAFKA_TOPIC", "github-stars")
DROPPED_TOPIC = os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped")
POLL_PERIOD = os.getenv("GITHUB_POLL_PERIOD", "120 sec")
PER_PAGE = os.getenv("GITHUB_PER_PAGE", "100")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
ALLOWLIST = os.getenv(
    "EVENT_ALLOWLIST",
    "WatchEvent,PushEvent,PullRequestEvent,IssuesEvent,"
    "IssueCommentEvent,ForkEvent,CreateEvent,PullRequestReviewEvent",
)
BACKPRESSURE = int(os.getenv("BACKPRESSURE_OBJECTS", "10000"))
EXPORT_DIR = os.getenv("FLOW_EXPORT_DIR", "/export")
LIVE_SOURCE = os.getenv("LIVE_SOURCE", "on")  # "off" = use only saved files
SAVE_RAW = os.getenv("SAVE_RAW_RESPONSES", "on")  # "on" = keep a copy of every live response
GROUP_NAME = "GitHub Star Rush"

# Full class names of the NiFi components we use
STD = "org.apache.nifi.processors.standard."
INVOKE_HTTP = STD + "InvokeHTTP"
GET_FILE = STD + "GetFile"
PUT_FILE = STD + "PutFile"
SPLIT_JSON = STD + "SplitJson"
EVAL_JSON = STD + "EvaluateJsonPath"
DETECT_DUP = STD + "DetectDuplicate"
ROUTE_ATTR = STD + "RouteOnAttribute"
REPLACE_TEXT = STD + "ReplaceText"
UPDATE_ATTR = "org.apache.nifi.processors.attributes.UpdateAttribute"
PUBLISH_KAFKA = "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6"
CACHE_SERVER = "org.apache.nifi.distributed.cache.server.map.DistributedMapCacheServer"
CACHE_CLIENT = (
    "org.apache.nifi.distributed.cache.client.DistributedMapCacheClientService"
)


# ---------------------------------------------------------------------------
# Small helper functions for the REST API
# ---------------------------------------------------------------------------
def call(method, path, body=None):
    """Send one request to NiFi and return the JSON answer."""
    response = requests.request(method, NIFI_API + path, json=body, timeout=60)
    if response.status_code >= 300:
        print(f"ERROR {method} {path} -> {response.status_code}\n{response.text}")
        sys.exit(1)
    return response.json() if response.text else {}


def wait_for_nifi():
    """NiFi needs a few minutes to start. Wait until the API answers."""
    print("Waiting for NiFi ...")
    for _ in range(90):
        try:
            if requests.get(NIFI_API + "/flow/about", timeout=5).status_code == 200:
                print("NiFi is up.")
                return
        except requests.exceptions.RequestException:
            pass
        time.sleep(5)
    print("NiFi did not start in time.")
    sys.exit(1)


def add_service(group_id, service_type, name, properties):
    body = {
        "revision": {"version": 0},
        "component": {"type": service_type, "name": name, "properties": properties},
    }
    return call("POST", f"/process-groups/{group_id}/controller-services", body)["id"]


def add_processor(
    group_id, proc_type, name, x, y, properties, auto_terminate=(), period=None
):
    """Create one processor. auto_terminate = relationships we do not use."""
    config = {
        "properties": properties,
        "autoTerminatedRelationships": list(auto_terminate),
    }
    if period:
        config["schedulingPeriod"] = period
    body = {
        "revision": {"version": 0},
        "component": {
            "type": proc_type,
            "name": name,
            "position": {"x": x, "y": y},
            "config": config,
        },
    }
    return call("POST", f"/process-groups/{group_id}/processors", body)["id"]


def connect(group_id, source_id, target_id, relationships):
    """Draw an arrow between two processors for the given relationships."""
    body = {
        "revision": {"version": 0},
        "component": {
            "source": {"id": source_id, "groupId": group_id, "type": "PROCESSOR"},
            "destination": {"id": target_id, "groupId": group_id, "type": "PROCESSOR"},
            "selectedRelationships": relationships,
            "backPressureObjectThreshold": BACKPRESSURE,
            "backPressureDataSizeThreshold": "1 GB",
        },
    }
    call("POST", f"/process-groups/{group_id}/connections", body)


def set_state(processor_id, state):
    """Change the run state of one processor (RUNNING, STOPPED or DISABLED)."""
    processor = call("GET", f"/processors/{processor_id}")
    call(
        "PUT",
        f"/processors/{processor_id}/run-status",
        {"revision": processor["revision"], "state": state},
    )


# ---------------------------------------------------------------------------
# Build the flow
# ---------------------------------------------------------------------------
def main():
    wait_for_nifi()

    root_id = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]

    # Do nothing if the flow already exists (NiFi keeps it in a Docker volume)
    existing = call("GET", f"/process-groups/{root_id}/process-groups")["processGroups"]
    if any(g["component"]["name"] == GROUP_NAME for g in existing):
        print(f"The flow '{GROUP_NAME}' already exists. Nothing to do.")
        print("To rebuild it from zero:  docker compose down -v")
        print("then:                     docker compose up -d --build")
        return

    group = call(
        "POST",
        f"/process-groups/{root_id}/process-groups",
        {
            "revision": {"version": 0},
            "component": {"name": GROUP_NAME, "position": {"x": 0, "y": 0}},
        },
    )
    g = group["id"]
    print("Created process group:", GROUP_NAME)

    # ----- Controller services (needed by DetectDuplicate) -----
    server_id = add_service(
        g,
        CACHE_SERVER,
        "Cache Server",
        {"Port": "4557", "Maximum Cache Entries": "100000"},
    )
    client_id = add_service(
        g,
        CACHE_CLIENT,
        "Cache Client",
        {"Server Hostname": "localhost", "Server Port": "4557"},
    )

    # ----- Source 1: live GitHub events -----
    http_props = {
        "HTTP Method": "GET",
        "Remote URL": f"https://api.github.com/events?per_page={PER_PAGE}",
        "Useragent": "student-github-star-rush-pipeline",
        "Connection Timeout": "10 secs",
        "Read Timeout": "20 secs",
        # Extra properties in InvokeHTTP become HTTP headers
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if GITHUB_TOKEN:  # optional token = more requests per hour
        http_props["Authorization"] = "Bearer " + GITHUB_TOKEN
    http = add_processor(
        g,
        INVOKE_HTTP,
        "1. Poll GitHub events (live)",
        0,
        0,
        http_props,
        auto_terminate=["Original", "Failure", "Retry", "No Retry"],
        period=POLL_PERIOD,
    )

    # ----- Source 2: saved fallback files from the input folder -----
    get_file = add_processor(
        g,
        GET_FILE,
        "1b. Read saved file (fallback)",
        0,
        -300,
        {
            "Input Directory": "/data/input",
            "File Filter": ".*\\.json",
            "Keep Source File": "false",
            "Polling Interval": "10 sec",
        },
        period="10 sec",
    )

    # ----- NEW: keep a copy of every live response (replay library) -----
    # InvokeHTTP "Response" goes to TWO places: SplitJson (the pipeline) and this branch.
    # The copy is written to /data/recorded (= data/recorded on your PC).
    # To replay later:  cp data/recorded/*.json data/input/
    name_file = add_processor(
        g,
        UPDATE_ATTR,
        "1c. Name raw file",
        500,
        -450,
        {"filename": "github_events_${now():format('yyyyMMdd_HHmmss')}.json"},
    )
    save_raw = add_processor(
        g,
        PUT_FILE,
        "1d. Save raw response (data/recorded)",
        1000,
        -450,
        {
            "Directory": "/data/recorded",
            "Conflict Resolution Strategy": "replace",
            "Create Missing Directories": "true",
        },
        auto_terminate=["success", "failure"],
    )

    # ----- Split the JSON array: one FlowFile per event -----
    split = add_processor(
        g,
        SPLIT_JSON,
        "2. Split events (one per FlowFile)",
        500,
        -150,
        {"JsonPath Expression": "$[*]"},
        auto_terminate=["failure", "original"],
    )

    # ----- Read the fields we need into attributes -----
    extract = add_processor(
        g,
        EVAL_JSON,
        "3. Extract fields",
        500,
        100,
        {
            "Destination": "flowfile-attribute",
            "Return Type": "auto-detect",
            "Path Not Found Behavior": "ignore",
            "Null Value Representation": "empty string",
            "event_id": "$.id",
            "event_type": "$.type",
            "repo_name": "$.repo.name",
            "actor_login": "$.actor.login",
            "created_at": "$.created_at",
        },
        auto_terminate=["failure", "unmatched"],
    )

    # ----- Skip events we already saw (two polls overlap) -----
    dedupe = add_processor(
        g,
        DETECT_DUP,
        "4. Skip duplicate events",
        500,
        350,
        {
            "Distributed Cache Service": client_id,
            "Cache Entry Identifier": "${event_id}",
            "FlowFile Description": "github event",
            "Age Off Duration": "1 hour",
            "Cache The Entry Identifier": "true",
        },
        auto_terminate=["failure"],
    )

    # ----- Flag bots and stars (the login is used only here, never published) -----
    flag = add_processor(
        g,
        UPDATE_ATTR,
        "5. Flag bot and star",
        1000,
        350,
        {
            "is_bot": "${actor_login:endsWith('[bot]')}",
            "is_star": "${event_type:equals('WatchEvent')}",
        },
    )

    # ----- THE FILTER (RouteOnAttribute) -----
    allowed = ",".join("'" + t.strip() + "'" for t in ALLOWLIST.split(","))
    route = add_processor(
        g,
        ROUTE_ATTR,
        "6. Filter events",
        1500,
        350,
        {
            "Routing Strategy": "Route to Property name",
            # card rule: stars are WatchEvents
            "star": "${event_type:equals('WatchEvent'):and(${repo_name:isEmpty():not()})}",
            # our own rule: the OTHER allowed event types (stars are not repeated here)
            "activity": "${event_type:equals('WatchEvent'):not()"
            ":and(${event_type:in(" + allowed + ")})"
            ":and(${repo_name:isEmpty():not()})}",
        },
    )

    # ----- Dropped path: add a reason, then build a small JSON -----
    reason_dup = add_processor(
        g,
        UPDATE_ATTR,
        "5b. Reason = duplicate",
        1000,
        650,
        {"drop_reason": "duplicate"},
    )
    reason_filter = add_processor(
        g,
        UPDATE_ATTR,
        "6b. Reason = not_relevant",
        1500,
        650,
        {"drop_reason": "not_relevant"},
    )
    dropped_json = add_processor(
        g,
        REPLACE_TEXT,
        "7b. Build dropped JSON",
        2000,
        650,
        {
            "Replacement Strategy": "Always Replace",
            "Evaluation Mode": "Entire text",
            "Regular Expression": "(?s)(^.*$)",
            "Replacement Value": '{"event_id":"${event_id}","event_type":"${event_type}",'
            '"reason":"${drop_reason}","created_at":"${created_at}"}',
        },
        auto_terminate=["failure"],
    )

    # ----- Kept path: build the JSON (no user name inside!) -----
    kept_json = add_processor(
        g,
        REPLACE_TEXT,
        "7. Build kept JSON",
        2000,
        350,
        {
            "Replacement Strategy": "Always Replace",
            "Evaluation Mode": "Entire text",
            "Regular Expression": "(?s)(^.*$)",
            "Replacement Value": '{"event_id":"${event_id}","event_type":"${event_type}",'
            '"repo":"${repo_name}","is_bot":${is_bot},"is_star":${is_star},'
            '"created_at":"${created_at}"}',
        },
        auto_terminate=["failure"],
    )

    # ----- Publish to Kafka (one JSON per message) -----
    def kafka_props(topic):
        return {
            "bootstrap.servers": KAFKA_BROKERS,
            "topic": topic,
            "acks": "all",
            "use-transactions": "false",
            "kafka-key": "${event_id}",
        }

    pub_kept = add_processor(
        g,
        PUBLISH_KAFKA,
        "8. Publish to Kafka (kept)",
        2500,
        350,
        kafka_props(KEPT_TOPIC),
        auto_terminate=["success"],
    )
    pub_dropped = add_processor(
        g,
        PUBLISH_KAFKA,
        "8b. Publish to Kafka (dropped)",
        2500,
        650,
        kafka_props(DROPPED_TOPIC),
        auto_terminate=["success"],
    )

    # ----- Connections (arrows) -----
    connect(g, http, split, ["Response"])
    if SAVE_RAW.lower() == "on":
        connect(g, http, name_file, ["Response"])   # second arrow = copy for the recorded folder
        connect(g, name_file, save_raw, ["success"])
    connect(g, get_file, split, ["success"])
    connect(g, split, extract, ["split"])
    connect(g, extract, dedupe, ["matched"])
    connect(g, dedupe, flag, ["non-duplicate"])
    connect(g, dedupe, reason_dup, ["duplicate"])
    connect(g, flag, route, ["success"])
    connect(g, route, kept_json, ["star", "activity"])
    connect(g, route, reason_filter, ["unmatched"])
    connect(g, reason_dup, dropped_json, ["success"])
    connect(g, reason_filter, dropped_json, ["success"])
    connect(g, kept_json, pub_kept, ["success"])
    connect(g, dropped_json, pub_dropped, ["success"])
    connect(g, pub_kept, pub_kept, ["failure"])  # retry on failure
    connect(g, pub_dropped, pub_dropped, ["failure"])
    print("Created processors and connections.")

    # ----- Fallback / test mode: switch the live GitHub processor OFF -----
    # DISABLED (not just stopped) so the group start below does not run it,
    # not even for one poll. Right click it in NiFi -> Enable to use it later.
    if LIVE_SOURCE.lower() == "off":
        set_state(http, "DISABLED")
        print("LIVE_SOURCE=off -> the live GitHub processor is disabled.")

    # ----- Enable the cache services, then start the processors -----
    call(
        "PUT",
        f"/flow/process-groups/{g}/controller-services",
        {"id": g, "state": "ENABLED"},
    )
    for _ in range(30):
        services = call("GET", f"/flow/process-groups/{g}/controller-services")[
            "controllerServices"
        ]
        mine = [s for s in services if s["id"] in (server_id, client_id)]
        if all(s["component"]["state"] == "ENABLED" for s in mine):
            break
        time.sleep(2)
    call("PUT", f"/flow/process-groups/{g}", {"id": g, "state": "RUNNING"})
    print("Flow started.")

    # ----- Check for problems -----
    time.sleep(3)
    processors = call("GET", f"/process-groups/{g}/processors")["processors"]
    for p in processors:
        errors = p["component"].get("validationErrors", [])
        if errors:
            print("WARNING:", p["component"]["name"], errors)

    # ----- Save a copy of the flow (deliverable: "exported flow definition") -----
    try:
        export = requests.get(f"{NIFI_API}/process-groups/{g}/download", timeout=60)
        if export.status_code == 200:
            os.makedirs(EXPORT_DIR, exist_ok=True)
            with open(os.path.join(EXPORT_DIR, "github_star_rush_flow.json"), "w") as f:
                f.write(export.text)
            print("Flow definition saved to nifi/flow-export/github_star_rush_flow.json")
        else:
            print("Could not export the flow, NiFi answered", export.status_code)
            print("Export it by hand: right click the group -> Download flow definition")
    except requests.exceptions.RequestException as error:
        print("Could not export the flow:", error)

    print("Done. Open NiFi: http://localhost:8080/nifi")


if __name__ == "__main__":
    main()