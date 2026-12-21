#!/usr/bin/env bash
# Two-process recovery audit. This is the scenario the November review failed:
# a service registers an instance, then goes silent; an *independent* process
# must still discover it after Nacos is killed and restarted.
#
# Usage (Git Bash on Windows, or any POSIX shell):
#   bash scripts/e2e_recovery.sh
#
# Requires a local Nacos 2.x at ../.nacos-tmp/nacos (standalone) and Java.
# The script starts and stops Nacos itself; it never touches a server it did
# not start. All state is in a scratch directory outside the repository.

set -u
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) EXE=".exe"; WINDOWS=1 ;;
  *) EXE=""; WINDOWS=0 ;;
esac
ROOT=$(cd "$(dirname "$0")/.." && pwd)
NACOS_DIR="$ROOT/../.nacos-tmp/nacos"
TMP="$ROOT/../.nacos-tmp"
LOG="$TMP/e2e-recovery.log"
OBS="$TMP/e2e-observer.log"
PROV="$TMP/e2e-provider.log"
NACOS_PID=""
PROV_PID=""
OBS_PID=""

log() { echo "[e2e] $*"; }

cleanup() {
  [ -n "$OBS_PID" ] && kill "$OBS_PID" 2>/dev/null
  [ -n "$PROV_PID" ] && kill "$PROV_PID" 2>/dev/null
  [ -n "$NACOS_PID" ] && kill "$NACOS_PID" 2>/dev/null
  wait 2>/dev/null
}
trap cleanup EXIT

start_nacos() {
  # Java does not understand Git Bash's /c/... paths. Convert when available.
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
    nacos.nacos) > "$TMP/e2e-nacos.log" 2>&1 &
  NACOS_PID=$!
  for _ in $(seq 1 40); do
    code=$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
      http://127.0.0.1:8848/nacos/v1/console/health/readiness)
    [ "$code" = "200" ] && return 0
    sleep 2
  done
  log "Nacos did not become ready; see $TMP/e2e-nacos.log"
  return 1
}

stop_nacos() {
  if [ -n "$NACOS_PID" ]; then
    kill "$NACOS_PID" 2>/dev/null
    wait "$NACOS_PID" 2>/dev/null
    NACOS_PID=""
  fi
  # Windows may leave a forked Java process holding the port. On POSIX the
  # `java -jar` above is the only process, so killing its PID is enough.
  if [ "$WINDOWS" = "1" ]; then
    pid=$(netstat -ano | grep LISTENING | grep ':8848' | awk '{print $5}' | head -1)
    if [ -n "$pid" ]; then
      taskkill //PID "$pid" //F >/dev/null 2>&1
    fi
  fi
  sleep 5
}

listen() {
  curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
    http://127.0.0.1:8848/nacos/v1/console/health/readiness
}

if [ "$(listen)" = "200" ]; then
  log "a server is already on 8848; refusing to disturb it"
  exit 1
fi

cd "$ROOT" || exit 1
moon build cmd/recovery_provider > /dev/null || exit 1
moon build cmd/recovery_observer > /dev/null || exit 1
start_nacos || exit 1

: > "$PROV"
: > "$OBS"
"$ROOT/_build/native/debug/build/cmd/recovery_provider/recovery_provider$EXE" \
  > "$PROV" 2>&1 & PROV_PID=$!
"$ROOT/_build/native/debug/build/cmd/recovery_observer/recovery_observer$EXE" \
  > "$OBS" 2>&1 & OBS_PID=$!
sleep 8
if ! grep -q 'OBSERVED 1' "$OBS"; then
  log "FAIL: observer did not see the instance before the outage"
  exit 1
fi
log "baseline: independent observer sees the instance"

# The exact failure point: stop the server while the provider stays silent.
MARK=$(wc -l < "$OBS")
stop_nacos
sleep 4
start_nacos || exit 1
sleep 16

if ! grep -q 'generation 1 -> 2' "$PROV"; then
  log "FAIL: provider did not rebuild its link"
  exit 1
fi
if ! grep -q 'replay_failures=0' "$PROV"; then
  log "FAIL: provider rebuilt its link but the replay failed"
  exit 1
fi
AFTER=$(tail -n +$((MARK + 1)) "$OBS")
if ! echo "$AFTER" | grep -q 'OBSERVED 1'; then
  log "FAIL: instance did not come back for the independent observer"
  exit 1
fi
log "PASS: silent provider re-registered automatically; observer sees it again"
