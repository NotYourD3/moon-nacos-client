#!/usr/bin/env bash
# Callback-listener audit. Complements e2e_recovery.sh: instead of naming
# registrations, this checks that a config listener registered once keeps
# firing for edits made by someone else — before and after a server restart.
#
# Usage (Git Bash on Windows, or any POSIX shell):
#   bash scripts/e2e_listener.sh
#
# Requires a local Nacos 2.x at ../.nacos-tmp/nacos (standalone) and Java.
# The script starts and stops Nacos itself and cleans up the key it uses.

set -u
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) EXE=".exe"; WINDOWS=1 ;;
  *) EXE=""; WINDOWS=0 ;;
esac
ROOT=$(cd "$(dirname "$0")/.." && pwd)
NACOS_DIR="$ROOT/../.nacos-tmp/nacos"
TMP="$ROOT/../.nacos-tmp"
WATCH_LOG="$TMP/e2e-listener-watch.log"
KEY="listener-watch.yaml"
GROUP="DEFAULT_GROUP"
BASE="http://127.0.0.1:8848/nacos"
NACOS_PID=""
WATCH_PID=""

log() { echo "[listener] $*"; }

cleanup() {
  [ -n "$WATCH_PID" ] && kill "$WATCH_PID" 2>/dev/null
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
    nacos.nacos) > "$TMP/e2e-listener-nacos.log" 2>&1 &
  NACOS_PID=$!
  for _ in $(seq 1 40); do
    code=$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
      "$BASE/v1/console/health/readiness")
    [ "$code" = "200" ] && return 0
    sleep 2
  done
  log "Nacos did not become ready; see $TMP/e2e-listener-nacos.log"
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
  sleep 5
}

publish() {
  curl --noproxy '*' -s -m 5 -X POST "$BASE/v1/cs/configs" \
    -d "dataId=$KEY&group=$GROUP&content=$1" -o /dev/null -w "%{http_code}"
}

if [ "$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" "$BASE/v1/console/health/readiness")" = "200" ]; then
  log "a server is already on 8848; refusing to disturb it"
  exit 1
fi

cd "$ROOT" || exit 1
moon build cmd/listener_watch > /dev/null || exit 1
start_nacos || exit 1

# Start from a clean key so the first callback is the one we trigger.
curl --noproxy '*' -s -m 5 -X DELETE "$BASE/v1/cs/configs?dataId=$KEY&group=$GROUP" > /dev/null
: > "$WATCH_LOG"
"$ROOT/_build/native/debug/build/cmd/listener_watch/listener_watch$EXE" \
  > "$WATCH_LOG" 2>&1 & WATCH_PID=$!
for _ in $(seq 1 20); do
  grep -q 'READY' "$WATCH_LOG" && break
  sleep 1
done
if ! grep -q 'READY' "$WATCH_LOG"; then
  log "FAIL: listener did not start"
  exit 1
fi
log "listener ready"

[ "$(publish from-curl-v1)" = "200" ] || { log "FAIL: publish v1 rejected"; exit 1; }
for _ in $(seq 1 20); do
  grep -q 'CALLBACK .*from-curl-v1' "$WATCH_LOG" && break
  sleep 1
done
if ! grep -q 'CALLBACK .*from-curl-v1' "$WATCH_LOG"; then
  log "FAIL: callback did not fire for an external edit"
  exit 1
fi
log "PASS: external edit delivered to the callback"

# The reconnect half: the listener must come back on its own.
stop_nacos
start_nacos || exit 1
sleep 12
if ! grep -q 'GENERATION 1 -> 2' "$WATCH_LOG"; then
  log "FAIL: client did not rebuild its link"
  exit 1
fi
[ "$(publish after-restart-v2)" = "200" ] || { log "FAIL: publish v2 rejected"; exit 1; }
for _ in $(seq 1 20); do
  grep -q 'CALLBACK .*after-restart-v2' "$WATCH_LOG" && break
  sleep 1
done
if ! grep -q 'CALLBACK .*after-restart-v2' "$WATCH_LOG"; then
  log "FAIL: callback did not fire after the server restart"
  exit 1
fi
log "PASS: callback still fires after a server restart"
