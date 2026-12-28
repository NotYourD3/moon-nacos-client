#!/usr/bin/env bash
# Persistent-instance audit. Registers one `ephemeral = false` instance through
# `PersistentInstanceRequest` and checks the properties that distinguish it from
# an ephemeral one:
#
#   1. an independent process sees the same endpoint once it is registered;
#   2. while the provider process holds a TCP listener on the advertised port
#      the server health check keeps it healthy;
#   3. the provider process is then killed — longer than an ephemeral instance
#      would survive without heartbeats — and the instance is still registered;
#   4. the Nacos server is restarted and the instance is still registered;
#   5. deregistering through the persistent path removes it.
#
# Usage (Git Bash on Windows, or any POSIX shell):
#   bash scripts/e2e_persistent.sh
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
BIN="$ROOT/_build/native/debug/build/cmd/persistent/persistent$EXE"
SERVE_LOG="$TMP/e2e-persistent-serve.log"
BASE="http://127.0.0.1:8848/nacos"
NACOS_PID=""
SERVE_PID=""

log() { echo "[persistent-e2e] $*"; }

cleanup() {
  [ -n "$SERVE_PID" ] && kill "$SERVE_PID" 2>/dev/null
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
    nacos.nacos) > "$TMP/e2e-persistent-nacos.log" 2>&1 &
  NACOS_PID=$!
  for _ in $(seq 1 40); do
    code=$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
      "$BASE/v1/console/health/readiness")
    [ "$code" = "200" ] && return 0
    sleep 2
  done
  log "Nacos did not become ready; see $TMP/e2e-persistent-nacos.log"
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

# Run one CLI mode, wait for its RESULT line, stop the process (it lingers on
# the read pump after printing), and echo what it wrote. Returns 0 on PASS.
run_mode() {
  local mode="$1"
  local out="$TMP/e2e-persistent-$mode.log"
  : > "$out"
  "$BIN" "$mode" > "$out" 2>&1 &
  local pid=$!
  for _ in $(seq 1 60); do
    grep -q 'RESULT:' "$out" && break
    sleep 0.25
  done
  kill "$pid" 2>/dev/null
  wait "$pid" 2>/dev/null
  cat "$out"
  grep -q 'RESULT: PASS' "$out"
}

if [ "$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
  "$BASE/v1/console/health/readiness")" = "200" ]; then
  log "a server is already on 8848; refusing to disturb it"
  exit 1
fi

cd "$ROOT" || exit 1
moon build cmd/persistent > /dev/null || exit 1
start_nacos || exit 1
# Give the naming_persistent_service_v2 raft group a moment to elect a leader.
sleep 6

# Clean any instance left by an earlier aborted run (the operator may have
# written it directly, so a failed first pass is not an error).
run_mode deregister > /dev/null 2>&1 || true

start_serve() {
  : > "$SERVE_LOG"
  "$BIN" serve > "$SERVE_LOG" 2>&1 &
  SERVE_PID=$!
  for _ in $(seq 1 60); do
    grep -q 'SERVING' "$SERVE_LOG" && return 0
    grep -q 'RESULT: FAIL' "$SERVE_LOG" && return 1
    sleep 0.25
  done
  return 1
}

if ! start_serve; then
  cat "$SERVE_LOG"
  log "FAIL: persistent provider did not start"
  exit 1
fi
log "provider registered and listening on 19077"

# The server's TCP health check runs on a timer; poll until the independent
# query reports the instance healthy and persistent.
healthy=0
for _ in $(seq 1 20); do
  out=$(run_mode query 2>&1 || true)
  echo "$out"
  if echo "$out" | grep -q 'OBSERVED 1 instance(s).*ephemeral=false healthy=true'; then
    healthy=1
    break
  fi
  sleep 1
done
if [ "$healthy" != "1" ]; then
  log "FAIL: independent query never saw the persistent instance as healthy"
  exit 1
fi
log "independent client sees ephemeral=false healthy=true"

# Kill the provider abruptly. An ephemeral instance would be gone once the
# connection is noticed dead; a persistent one must survive on its own.
kill "$SERVE_PID" 2>/dev/null
wait "$SERVE_PID" 2>/dev/null
SERVE_PID=""
log "provider killed; waiting past the ephemeral heartbeat window"
sleep 22

out=$(run_mode query 2>&1 || true)
echo "$out"
if ! echo "$out" | grep -q 'OBSERVED 1 instance(s).*ephemeral=false'; then
  log "FAIL: instance vanished with its registering client"
  exit 1
fi
log "instance survived the registering client's death"

# Restart Nacos: persistent registrations live in the raft-backed store.
stop_nacos
start_nacos || exit 1
sleep 6
out=$(run_mode query 2>&1 || true)
echo "$out"
if ! echo "$out" | grep -q 'OBSERVED 1 instance(s).*ephemeral=false'; then
  log "FAIL: instance did not survive a server restart"
  exit 1
fi
log "instance survived a Nacos restart"

# Deregistration must take the persistent path; the wrong payload class would
# hit the ephemeral store, return success, and leave the instance listed.
if ! run_mode deregister; then
  log "FAIL: deregister did not report success"
  exit 1
fi
out=$(run_mode query 2>&1 || true)
echo "$out"
if ! echo "$out" | grep -q 'OBSERVED 0 instance(s)'; then
  log "FAIL: instance still listed after deregister"
  exit 1
fi
log "PASS: persistent lifecycle verified end to end"
