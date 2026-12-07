#!/usr/bin/env bash
# =============================================================================
# start_all.sh - starts the whole GitHub Star Rush project from zero.
#
#   NiFi -> Kafka -> Spark Streaming -> Spark Thrift Server -> Superset
#
# Usage (from the project root, the folder that has docker-compose.yml):
#   bash start_all.sh            # clean start (deletes old Kafka/NiFi/Spark state)
#   bash start_all.sh --keep     # start again but KEEP the old data
#   bash start_all.sh --no-logs  # do not follow the Spark console at the end
# =============================================================================
set -u

CLEAN=1
FOLLOW_LOGS=1
for arg in "$@"; do
  case "$arg" in
    --keep)    CLEAN=0 ;;
    --no-logs) FOLLOW_LOGS=0 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
  esac
done

# ---------- colours ----------
if [ -t 1 ]; then
  G="\033[1;32m"; R="\033[1;31m"; Y="\033[1;33m"; B="\033[1;34m"; N="\033[0m"
else
  G=""; R=""; Y=""; B=""; N=""
fi
step() { echo -e "\n${B}==> $1${N}"; }
ok()   { echo -e "${G}  ✔ $1${N}"; }
warn() { echo -e "${Y}  ! $1${N}"; }
fail() { echo -e "${R}  ✘ $1${N}"; exit 1; }

# Always work from the folder where this script lives
cd "$(dirname "$0")" || exit 1

# ---------- 1. checks ----------
step "1/7  Checking requirements"
command -v docker >/dev/null 2>&1 || fail "Docker is not installed."
docker info >/dev/null 2>&1       || fail "Docker is not running. Start Docker Desktop first."
if docker compose version >/dev/null 2>&1; then
  DC="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
  DC="docker-compose"
else
  fail "docker compose is not available."
fi
[ -f docker-compose.yml ] || fail "docker-compose.yml not found. Run this script from the project root."
ok "Docker is ready ($DC)"

if [ -f .env ]; then
  ok ".env found"
else
  warn ".env not found - default values will be used"
fi
if [ -f .env ] && ! grep -q '^STAR_WINDOW_MIN=' .env; then
  warn "STAR_WINDOW_MIN is not in .env (default 60 is used)"
fi
if ! grep -q 'data/recorded' docker-compose.yml; then
  warn "docker-compose.yml has no './data/recorded:/data/recorded' volume in the nifi service."
  warn "NiFi cannot save the raw GitHub files until you add it."
fi

# ---------- 2. folders ----------
step "2/7  Preparing folders"
mkdir -p data/input data/recorded data/output checkpoints nifi/flow-export
chmod -R 777 data checkpoints nifi/flow-export 2>/dev/null || warn "chmod needs sudo here (run: sudo chmod -R 777 data checkpoints nifi/flow-export)"
ok "data/input  data/recorded  data/output  checkpoints  nifi/flow-export"

# ---------- 3. clean ----------
step "3/7  Stopping old containers"
if [ "$CLEAN" -eq 1 ]; then
  $DC down -v --remove-orphans
  ok "Old containers and volumes removed (clean start)"
  rm -rf checkpoints/* 2>/dev/null
  ok "Old Spark checkpoints removed"
else
  $DC down --remove-orphans
  ok "Containers stopped (data kept)"
fi

# ---------- 4. build and start ----------
step "4/7  Building and starting all services (first time can take several minutes)"
$DC up -d --build || fail "docker compose up failed. Run: $DC logs --tail=50"
ok "Services started"

# ---------- helpers ----------
wait_for_log() {   # wait_for_log <service> <text> <max_seconds>
  local service="$1" text="$2" max="$3" waited=0
  while [ "$waited" -lt "$max" ]; do
    if $DC logs --no-color --tail=200 "$service" 2>/dev/null | grep -Eq "$text"; then
      return 0
    fi
    sleep 5; waited=$((waited + 5))
    printf "."
  done
  echo
  return 1
}

# ---------- 5. NiFi flow ----------
step "5/7  Waiting for NiFi to build the flow (3-5 minutes)"
if wait_for_log nifi-deployer "Done. Open NiFi|Nothing to do" 600; then
  echo; ok "NiFi flow is ready"
else
  warn "NiFi flow is not ready yet. Check:  $DC logs nifi-deployer | tail -30"
fi

PY=""
for cand in python3 python py; do
  if command -v "$cand" >/dev/null 2>&1 && "$cand" -c "import sys" >/dev/null 2>&1; then PY="$cand"; break; fi
done

N_PROC=""
if [ -n "$PY" ]; then
  GID=$(curl -s http://localhost:8080/nifi-api/flow/process-groups/root 2>/dev/null | "$PY" -c "
import sys, json
try:
    d = json.load(sys.stdin)['processGroupFlow']['flow']['processGroups']
    print(d[0]['id'] if d else '')
except Exception:
    print('')" 2>/dev/null)
  if [ -n "${GID:-}" ]; then
    N_PROC=$(curl -s "http://localhost:8080/nifi-api/process-groups/${GID}/processors" 2>/dev/null | "$PY" -c "
import sys, json
try:
    print(len(json.load(sys.stdin)['processors']))
except Exception:
    print('')" 2>/dev/null)
  fi
fi
if [ -n "$N_PROC" ]; then
  ok "NiFi processors inside the group 'GitHub Star Rush': ${N_PROC} (expected 15)"
  if [ "$N_PROC" != "15" ]; then
    warn "The flow is an older version. For the newest flow run a clean start:  bash start_all.sh"
  fi
else
  warn "Could not count the NiFi processors from here (this is only a check). Open NiFi and double-click the group 'GitHub Star Rush'."
fi

# ---------- 6. Spark + Superset ----------
step "6/7  Waiting for Spark"
if wait_for_log spark "streaming queries running" 300; then
  echo; ok "Spark streaming queries are running"
else
  warn "Spark is not ready yet. Check:  $DC logs --tail=50 spark"
fi

step "     Waiting for the Superset dashboard"
if wait_for_log superset-setup "DONE" 600; then
  echo; ok "Superset dashboard created"
else
  warn "Dashboard not ready yet. Check:  $DC logs superset-setup | tail -30"
fi

# ---------- 7. summary ----------
step "7/7  Status"
$DC ps
echo
echo -e "${G}=====================  READY  =====================${N}"
echo "  NiFi      : http://localhost:8080/nifi"
echo "  Superset  : http://localhost:8088/superset/dashboard/github-star-rush/   (admin / admin)"
echo "  Spark UI  : http://localhost:4040"
echo
echo
echo "  Docker ports (host -> container):"
$DC ps --format '    {{.Service}}: {{.Ports}}' 2>/dev/null | grep -E 'kafka|nifi|spark|superset' | grep -v 'deployer\|setup\|init'
echo
echo "  Raw GitHub files : data/recorded/"
echo "  CSV snapshots    : data/output/"
echo "  Spark console    : $DC logs -f --tail=0 spark"
echo "  Stop everything  : $DC down"
echo -e "${G}===================================================${N}"

if [ "$FOLLOW_LOGS" -eq 1 ]; then
  echo
  echo "Following the Spark console now (Ctrl+C only stops the view, the project keeps running)..."
  $DC logs -f --tail=0 spark
fi