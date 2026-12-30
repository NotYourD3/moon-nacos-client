#!/usr/bin/env bash
# Restart-under-traffic audit. While `cmd/flap` keeps a registration, a service
# subscription, a config listener and a request loop alive, Nacos is killed and
# restarted several times. After every restart the script checks the things a
# silent client would hide:
#
#   - the ephemeral instance is back in the server's registry (seen over HTTP,
#     not by the client itself);
#   - editing the listened config still fires the callback;
#   - the client's own request loop recovers (reads_ok keeps growing).
#
# Usage (Git Bash on Windows, or any POSIX shell):
#   bash scripts/e2e_flap.sh
#
# Requires a local Nacos 2.x at ../.nacos-tmp/nacos (standalone) and Java.
# The script starts and stops Nacos itself; it never touches a server it did
# not start.

set -u
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) EXE=".exe"; WINDOWS=1 ;;
  *) EXE=""; WINDOWS=0 ;;
esac
ROOT=$(cd "$(dirname "$0")/.." && pwd)
NACOS_DIR="$ROOT/../.nacos-tmp/nacos"
TMP="$ROOT/../.nacos-tmp"
LOG="$TMP/e2e-flap.log"
KEY="flap.yaml"
GROUP="FLAP_GROUP"
BASE="http://127.0.0.1:8848/nacos"
NACOS_PID=""
CLIENT_PID=""

log() { echo "[flap-e2e] $*"; }

cleanup() {
  [ -n "$CLIENT_PID" ] && kill "$CLIENT_PID" 2>/dev/null
  [ -n "$NACOS_PID" ] && kill "$NACOS_PID" 2>/dev/null
  wait 2>/dev/null
}
trap cleanup EXIT

start_nacos() {
  if command -v cygpath >/dev/null 2>&1; then
    JAVA_NACOS_DIR=$(cygpath -m "$NACOS_DIR")
  else
    JAVA_NACOS_DIR="$NACOS_DIR"
  fi
  (cd "$NACOS_DIR" && env -u SERVER__PORT -u SERVER_PORT java \
    -Xms512m -Xmx1024m -Xmn256m \
    -Dnacos.standalone=true \
    -Dloader.path="$JAVA_NACOS_DIR/plugins" \
    -Dnacos.home="$JAVA_NACOS_DIR" \
    -jar target/nacos-server.jar \
    --spring.config.additional-location=file:"$JAVA_NACOS_DIR"/conf/ \
    --logging.config="$JAVA_NACOS_DIR"/conf/nacos-logback.xml \
    nacos.nacos) > "$TMP/e2e-flap-nacos.log" 2>&1 &
  NACOS_PID=$!
  for _ in $(seq 1 40); do
    code=$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
      "$BASE/v1/console/health/readiness")
    [ "$code" = "200" ] && return 0
    sleep 2
  done
  log "Nacos did not become ready; see $TMP/e2e-flap-nacos.log"
  return 1
}

stop_nacos() {
  if [ -n "$NACOS_PID" ]; then
    kill "$NACOS_PID" 2>/dev/null
    wait "$NACOS_PID" 2>/dev/null
    NACOS_PID=""
  fi
  if [ "$WINDOWS" = "1" ]; then
    pid=$(netstat -ano | grep LISTENING | grep ':8848' | awk '{print $5}' | head -1)
    if [ -n "$pid" ]; then
      taskkill //PID "$pid" //F >/dev/null 2>&1
    fi
  fi
  sleep 4
}

publish() {
  curl --noproxy '*' -s -m 5 -X POST "$BASE/v1/cs/configs" \
    -d "dataId=$KEY&group=$GROUP&content=$1" -o /dev/null -w "%{http_code}"
}

# Number of registered instances for flap-svc as the server reports them.
instance_count() {
  curl --noproxy '*' -s -m 5 \
    "$BASE/v1/ns/instance/list?serviceName=flap-svc&groupName=$GROUP" |
    grep -o '"port":19101' | wc -l | tr -d ' '
}

# Last STATUS line's reads_ok counter.
reads_ok() {
  grep '\[flap\] STATUS' "$LOG" 2>/dev/null | tail -1 |
    grep -o 'reads_ok=[0-9]*' | cut -d= -f2
}

if [ "$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
  "$BASE/v1/console/health/readiness")" = "200" ]; then
  log "a server is already on 8848; refusing to disturb it"
  exit 1
fi

cd "$ROOT" || exit 1
moon build cmd/flap > /dev/null || exit 1
start_nacos || exit 1

: > "$LOG"
"$ROOT/_build/native/debug/build/cmd/flap/flap$EXE" > "$LOG" 2>&1 &
CLIENT_PID=$!
for _ in $(seq 1 30); do
  grep -q 'READY' "$LOG" && break
  sleep 1
done
if ! grep -q 'READY' "$LOG"; then
  cat "$LOG"
  log "FAIL: client did not become ready"
  exit 1
fi
log "client ready"

[ "$(publish v0)" = "200" ] || { log "FAIL: publish v0 rejected"; exit 1; }
for _ in $(seq 1 20); do
  grep -q 'CALLBACK .*=v0' "$LOG" && break
  sleep 0.5
done
grep -q 'CALLBACK .*=v0' "$LOG" || { cat "$LOG"; log "FAIL: v0 callback missing"; exit 1; }

for _ in $(seq 1 20); do
  [ "$(instance_count)" = "1" ] && break
  sleep 0.5
done
if [ "$(instance_count)" != "1" ]; then
  log "FAIL: instance not registered before the outage"
  exit 1
fi
log "baseline: callback fired and instance is listed by the server"

for cycle in 1 2 3; do
  log "cycle $cycle: stopping Nacos"
  stop_nacos
  sleep 2
  if ! kill -0 "$CLIENT_PID" 2>/dev/null; then
    cat "$LOG"
    log "FAIL: client exited during the outage"
    exit 1
  fi
  start_nacos || exit 1
  log "cycle $cycle: Nacos restarted"
  for _ in $(seq 1 60); do
    [ "$(instance_count)" = "1" ] && break
    sleep 0.5
  done
  if [ "$(instance_count)" != "1" ]; then
    cat "$LOG"
    log "FAIL: cycle $cycle: instance did not come back after restart"
    exit 1
  fi
  gens=0
  for _ in $(seq 1 30); do
    gens=$(grep -c '\[flap\] GENERATION' "$LOG")
    [ "$gens" -ge "$cycle" ] && break
    sleep 0.5
  done
  if [ "$gens" -lt "$cycle" ]; then
    cat "$LOG"
    log "FAIL: cycle $cycle: client did not notice the reconnect"
    exit 1
  fi
  [ "$(publish "v$cycle")" = "200" ] || { log "FAIL: publish v$cycle rejected"; exit 1; }
  ok=0
  for _ in $(seq 1 40); do
    if grep -q "CALLBACK .*=v$cycle" "$LOG"; then
      ok=1
      break
    fi
    sleep 0.5
  done
  if [ "$ok" != "1" ]; then
    cat "$LOG"
    log "FAIL: cycle $cycle: callback did not fire after restart"
    exit 1
  fi
  before=$(reads_ok)
  sleep 3
  after=$(reads_ok)
  if [ -z "$before" ] || [ -z "$after" ] || [ "$after" -le "$before" ]; then
    cat "$LOG"
    log "FAIL: cycle $cycle: request loop did not recover (reads_ok $before -> $after)"
    exit 1
  fi
  log "cycle $cycle: instance back, callback fired, reads_ok $before -> $after"
done

log "PASS: registration, listener and request loop survived three restarts"
