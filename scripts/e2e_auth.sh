#!/usr/bin/env bash
# Token-refresh audit. Starts Nacos with authentication enabled and a 15 second
# token expiry, then runs `cmd/auth_refresh`, which keeps reading config and
# querying naming for 40 seconds — well past several token lifetimes. Without a
# refresh on the request path those calls would start failing as soon as the
# first token expired.
#
# The script also publishes a config change after the first token has expired
# and requires the listener callback to arrive.
#
# Usage (Git Bash on Windows, or any POSIX shell):
#   bash scripts/e2e_auth.sh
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
LOG="$TMP/e2e-auth.log"
GROUP="AUTH_GROUP"
KEY="auth.yaml"
USER_NAME="nacos"
PASSWORD="devpass123"
BASE="http://127.0.0.1:8848/nacos"
TOKEN_SECRET="MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
NACOS_TOKEN_TTL="15"
NACOS_PID=""
CLIENT_PID=""

log() { echo "[auth-e2e] $*"; }

cleanup() {
  [ -n "$CLIENT_PID" ] && kill "$CLIENT_PID" 2>/dev/null
  [ -n "$NACOS_PID" ] && kill "$NACOS_PID" 2>/dev/null
  wait 2>/dev/null
}
trap cleanup EXIT

start_nacos() {
  # Extra Spring-style flags, if any, come from the first argument.
  local extra="$1"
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
    $extra nacos.nacos) > "$TMP/e2e-auth-nacos.log" 2>&1 &
  NACOS_PID=$!
  for _ in $(seq 1 45); do
    code=$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
      "$BASE/v1/console/health/readiness")
    [ "$code" = "200" ] && return 0
    sleep 2
  done
  log "Nacos did not become ready; see $TMP/e2e-auth-nacos.log"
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

login_token() {
  curl --noproxy '*' -s -m 5 -X POST "$BASE/v1/auth/login" \
    -d "username=$USER_NAME&password=$PASSWORD" |
    sed -n 's/.*"accessToken":"\([^"]*\)".*/\1/p'
}

# Publish the initial content and a marker change; needs a fresh token because
# the server enforces auth on the config endpoints too.
publish() {
  local token="$1" content="$2"
  curl --noproxy '*' -s -m 5 -X POST \
    "$BASE/v1/cs/configs?accessToken=$token" \
    -d "dataId=$KEY&group=$GROUP&content=$content" -o /dev/null -w "%{http_code}"
}

if [ "$(curl --noproxy '*' -s -m 2 -o /dev/null -w "%{http_code}" \
  "$BASE/v1/console/health/readiness")" = "200" ]; then
  log "a server is already on 8848; refusing to disturb it"
  exit 1
fi

cd "$ROOT" || exit 1
moon build cmd/auth_refresh > /dev/null || exit 1

# Phase 1: no-auth server to make sure the test account exists and is a global
# admin. Nacos starts with an empty user table in embedded mode and its auth
# user cache (`nacos.core.auth.caching.enabled`, on by default) is empty too;
# turning the cache off in phase 2 makes login read the Derby table directly.
log "phase 1: preparing test user on an auth-disabled server"
start_nacos "" || exit 1
# Nacos 2.4.x no longer seeds a default admin in embedded mode: the first
# admin is created through the admin-init endpoint (creating ROLE_ADMIN through
# the roles API is rejected). It returns 409 once an admin exists.
admin=$(curl --noproxy '*' -s -m 5 -X POST "$BASE/v1/auth/users/admin" \
  -d "password=$PASSWORD")
case "$admin" in
  *"have admin user"*) log "admin user already exists" ;;
  *"$USER_NAME"*) log "admin user $USER_NAME created" ;;
  *) log "admin init returned: $admin" ;;
esac
stop_nacos

# Phase 2: auth enabled, short token lifetime.
log "phase 2: starting auth-enabled server (token ttl ${NACOS_TOKEN_TTL}s)"
start_nacos "--nacos.core.auth.enabled=true --nacos.core.auth.caching.enabled=false --nacos.core.auth.plugin.nacos.token.secret.key=$TOKEN_SECRET --nacos.core.auth.server.identity.key=serverIdentity --nacos.core.auth.server.identity.value=security --nacos.core.auth.plugin.nacos.token.expire.seconds=$NACOS_TOKEN_TTL" || exit 1

token=$(login_token)
if [ -z "$token" ]; then
  log "FAIL: login with $USER_NAME failed on the auth-enabled server"
  curl --noproxy '*' -s -m 5 -X POST "$BASE/v1/auth/login" \
    -d "username=$USER_NAME&password=$PASSWORD"
  echo
  exit 1
fi
log "login ok (token length ${#token})"

token=$(login_token)
publish "$token" "initial" > /dev/null

: > "$LOG"
"$ROOT/_build/native/debug/build/cmd/auth_refresh/auth_refresh$EXE" > "$LOG" 2>&1 &
CLIENT_PID=$!
for _ in $(seq 1 30); do
  grep -q 'READY' "$LOG" && break
  sleep 1
done
if ! grep -q 'READY' "$LOG"; then
  cat "$LOG"
  log "FAIL: client never reached READY"
  exit 1
fi

# Wait past the first token expiry, then publish a change with a fresh token.
sleep 18
token=$(login_token)
code=$(publish "$token" "after-token-expiry")
log "publish after expiry -> HTTP $code"

for _ in $(seq 1 40); do
  grep -q 'RESULT:' "$LOG" && break
  sleep 1
done
# Give the callback a moment to be logged after the last status line.
sleep 1

grep -q 'RESULT: PASS' "$LOG" || { cat "$LOG"; log "FAIL: client reported failure"; exit 1; }
grep -q 'CALLBACK .*after-token-expiry' "$LOG" || {
  cat "$LOG"
  log "FAIL: callback for the post-expiry publish never arrived"
  exit 1
}
if grep -q 'GENERATION' "$LOG"; then
  cat "$LOG"
  log "FAIL: connection generation changed during the run"
  exit 1
fi
tail -3 "$LOG"
log "PASS: token refreshed across expiries, requests and callbacks stayed healthy"
