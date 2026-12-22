#!/usr/bin/env bash
#
# smoke-alerts.sh — a firing monitor becomes a visible notification delivery.
#
#   scry query ── scalar SQL ── scry alert ── object storage
#                                   ▲
#   scry web ── /api/v1/alerts/* ───┘
#
# Asserts:
#   1. A monitor that names a notification target fires, and its notification is
#      attempted. The target is a name that cannot resolve (RFC 6761 `.invalid`),
#      because deliveries only ever go to public HTTPS receivers; accepted
#      deliveries are covered by the scry-alertd tests with a scripted receiver.
#   2. The browser's proxy lists the delivery, its counts, and its attempts.
#   3. A silence holds the notifications of two monitors without an attempt.
#      Ending it early sends the one that still fires and drops the one that is
#      over.
#   4. An alertd that lost its local database rebuilds the same delivery, with
#      its attempts, from object storage.
#
# Needs the dev S3 store (scripts/dev-seaweedfs-up.sh). It creates its own bucket
# there and removes it afterwards, so `scry-dev` is left alone.
#
# Env knobs: QUERYD, ALERTD, WEB (listen addresses), SKIP_BUILD=1 to reuse
# target/release/scry, HOLD=1 to keep everything running after the checks, for
# looking at the UI.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

QUERYD="${QUERYD:-127.0.0.1:14460}"
ALERTD="${ALERTD:-127.0.0.1:14461}"
WEB="${WEB:-127.0.0.1:14462}"
PASS="smoke-secret"
export SCRY_ALERTD_TOKEN="smoke-token-0123456789abcdef0123456789"
export SCRY_WEBUI_ALERTD_TOKEN="$SCRY_ALERTD_TOKEN"
export SCRY_ALERTD_TARGET_KEY_CURRENT="smoke:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

TMP="$(mktemp -d)"
PIDS=()
BUCKET_CREATED=""
cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [ -n "$BUCKET_CREATED" ]; then
    aws_dev_s3 s3 rb "s3://$BUCKET_CREATED" --force >/dev/null || echo "warning: bucket $BUCKET_CREATED was not removed" >&2
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  for f in queryd alertd web; do
    [ -f "$TMP/$f.log" ] && { echo "---- $f.log (tail) ----" >&2; tail -20 "$TMP/$f.log" >&2; }
  done
  exit 1
}
ok() { echo "  ok: $*"; }

# shellcheck source=lib/dev-objstore.sh
. "$ROOT/scripts/lib/dev-objstore.sh"
load_dev_objstore smoke-alerts
export SCRY_OBJSTORE_BUCKET="scry-smoke-alerts-$$"
aws_dev_s3 s3 mb "s3://$SCRY_OBJSTORE_BUCKET" >/dev/null || fail "could not create bucket $SCRY_OBJSTORE_BUCKET"
BUCKET_CREATED="$SCRY_OBJSTORE_BUCKET"

if [ "${SKIP_BUILD:-0}" != 1 ]; then
  echo "== building the frontend bundle and release scry =="
  ( cd desktop && bun run build ) >"$TMP/build.log" 2>&1 || { cat "$TMP/build.log"; fail "frontend build failed"; }
  cargo build --release -p scry >"$TMP/build.log" 2>&1 || { cat "$TMP/build.log"; fail "build failed"; }
fi
SCRY=./target/release/scry

wait_bind() {
  local addr=$1
  for _ in $(seq 1 150); do
    (exec 3<>"/dev/tcp/${addr%:*}/${addr##*:}") 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

start_alertd() {
  "$SCRY" alert --alerts-db "$TMP/$1.sqlite" --mode single-writer --queryd "local=$QUERYD" \
    --control-listen "$ALERTD" --evaluation-delay 0 --public-url "http://$WEB" serve >>"$TMP/alertd.log" 2>&1 &
  ALERTD_PID=$!
  PIDS+=("$ALERTD_PID")
  wait_bind "$ALERTD" || fail "scry alert did not start"
}

# alertd METHOD PATH BODY [REVISION] — a mutation, sent straight to alertd: the
# browser proxy only accepts mutations over HTTPS.
alertd() {
  curl -sS --fail-with-body -X "$1" "http://$ALERTD/v1/$2" -H "authorization: Bearer $SCRY_ALERTD_TOKEN" \
    -H "idempotency-key: $(cat /proc/sys/kernel/random/uuid)" -H "if-match: \"${4:-0}\"" \
    -H 'content-type: application/json' -d "$3"
}
web() { curl -sS --fail-with-body -b "$TMP/cookies" -H 'x-scry-target: local' "http://$WEB/api/v1/alerts/$1"; }
# json EXPR — evaluate EXPR over the JSON document `d` read from stdin.
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

echo "== starting query, alert, and web =="
"$SCRY" alert --alerts-db "$TMP/first.sqlite" init >"$TMP/alertd.log" 2>&1 || fail "alert init failed"
"$SCRY" query --listen "$QUERYD" --catalog "$TMP/catalog.sqlite" >"$TMP/queryd.log" 2>&1 &
PIDS+=($!)
wait_bind "$QUERYD" || fail "scry query did not start"
start_alertd first
SCRY_WEBUI_PASSWORD="$PASS" "$SCRY" web --listen "$WEB" --queryd "local=$QUERYD" \
  --alertd "local=http://$ALERTD" --insecure-cookie >"$TMP/web.log" 2>&1 &
PIDS+=($!)
wait_bind "$WEB" || fail "scry web did not start"
curl -sS --fail-with-body -c "$TMP/cookies" -H 'content-type: application/json' \
  -d "{\"password\":\"$PASS\"}" "http://$WEB/api/login" || fail "login failed"

echo "== a firing monitor notifies its target =="
TARGET=$(alertd POST notification-targets '{"schema_version":1,"name":"Pager","enabled":true,
  "kind":{"type":"webhook","url":"https://receiver.invalid/hook"},"timeout_ms":2000,"headers":[],
  "format":{"type":"builtin","format_id":"generic_json"},"secret":{"action":"set","value":"smoke"}}' | json 'd["id"]') \
  || fail "creating the notification target failed"
# monitor ID REVISION NAME ENABLED — a monitor that fires while it is enabled.
monitor() {
  echo "{\"schema_version\":1,\"id\":\"$1\",\"revision\":\"$2\",\"name\":\"$3\",
  \"enabled\":$4,\"query\":{\"target_id\":\"local\",\"signal\":\"metrics\",\"matchers\":[],\"lookback_seconds\":60,
  \"sql\":\"SELECT count(*) AS value FROM metrics\"},\"condition\":{\"comparator\":\"gte\",\"threshold\":0},
  \"every_seconds\":10,\"jitter_seconds\":0,\"for_seconds\":0,\"recover_for_seconds\":0,\"no_data\":\"firing\",
  \"execution_error\":\"error\",\"labels\":[],\"annotations\":[],\"notification_target_ids\":[\"$TARGET\"],
  \"created_at_unix_nano\":\"1\",\"updated_at_unix_nano\":\"1\"}"
}
MONITOR=$(cat /proc/sys/kernel/random/uuid)
alertd POST monitors "$(monitor "$MONITOR" 1 "Always firing" true)" >"$TMP/monitor.json" || fail "creating the monitor failed: $(cat "$TMP/monitor.json")"

# Sets EVENT once the monitor's delivery has a failed attempt.
await_attempt() {
  for _ in $(seq 1 300); do
    EVENT=$(web "notification-deliveries?monitor=$MONITOR" | json \
      'next((r["event_id"] for r in d["deliveries"] if r["status"]=="retrying" and r["last_error_class"]=="dns"), "")')
    [ -n "$EVENT" ] && return 0
    sleep 0.1
  done
  return 1
}
await_attempt || fail "no attempted delivery: $(web "notification-deliveries?monitor=$MONITOR")"
ok "the notification was attempted and will be retried"

FIRST="$EVENT"
[ "$(web notification-deliveries/summary | json '[(c["status"], c["count"]) for c in d["counts"]]')" = "[('retrying', 1)]" ] \
  || fail "unexpected counts: $(web notification-deliveries/summary)"
[ "$(web "notification-deliveries/$FIRST" | json 'd["results"][0]["outcome"], d["delivery"]["target_name"]')" = "retryable_failure Pager" ] \
  || fail "unexpected detail: $(web "notification-deliveries/$FIRST")"
ok "the browser proxy serves counts and attempts"

echo "== a silence holds notifications =="
# await_delivery MONITOR EXPR — wait until EXPR holds for the monitor's deliveries `d`.
await_delivery() {
  for _ in $(seq 1 300); do
    [ "$(web "notification-deliveries?monitor=$1" | json "(lambda d: $2)(d['deliveries'])")" = True ] && return 0
    sleep 0.1
  done
  return 1
}
OUTLASTS=$(cat /proc/sys/kernel/random/uuid)
ENDS=$(cat /proc/sys/kernel/random/uuid)
set_monitors() { # REVISION OUTLASTS_ENABLED ENDS_ENABLED
  local method=PUT outlasts="monitors/$OUTLASTS" ends="monitors/$ENDS"
  [ "$1" = 1 ] && method=POST outlasts=monitors ends=monitors
  alertd "$method" "$outlasts" "$(monitor "$OUTLASTS" "$1" "Outlasts its silence" "$2")" "$(($1 - 1))" >/dev/null &&
    alertd "$method" "$ends" "$(monitor "$ENDS" "$1" "Ends while silenced" "$3")" "$(($1 - 1))" >/dev/null
}
set_monitors 1 false false || fail "creating the silenced monitors failed"
SILENCE=$(alertd POST silences "{\"scope\":{\"kind\":\"monitors\",\"ids\":[\"$OUTLASTS\",\"$ENDS\"]},\"reason\":\"smoke\",
  \"ends_at_unix_nano\":\"$(($(date +%s) + 3600))000000000\"}" | json 'd["id"]') || fail "creating the silence failed"
[ "$(web silences | json '[(s["status"], s["reason"]) for s in d["silences"]]')" = "[('active', 'smoke')]" ] \
  || fail "unexpected silences: $(web silences)"
set_monitors 2 true true || fail "enabling the silenced monitors failed"
for m in "$OUTLASTS" "$ENDS"; do
  await_delivery "$m" 'len(d) == 1 and d[0]["held"] and d[0]["attempt_count"] == 0' \
    || fail "not held: $(web "notification-deliveries?monitor=$m")"
done
ok "both notifications are held"
set_monitors 3 true false || fail "disabling a silenced monitor failed"
alertd DELETE "silences/$SILENCE" "" 1 >/dev/null || fail "ending the silence failed"
await_delivery "$OUTLASTS" 'len(d) == 1 and d[0]["last_error_class"] == "dns"' \
  || fail "not sent: $(web "notification-deliveries?monitor=$OUTLASTS")"
DROPPED='len(d) > 0 and all(e["status"] == "silenced" and e["attempt_count"] == 0 for e in d)'
await_delivery "$ENDS" "$DROPPED" || fail "not dropped: $(web "notification-deliveries?monitor=$ENDS")"
ok "ending it sends what still fires and drops what is over"

echo "== a lost local database is rebuilt =="
COUNT=$(web "notification-deliveries?limit=10" | json 'len(d["deliveries"])')
kill "$ALERTD_PID"; wait "$ALERTD_PID" 2>/dev/null || true
start_alertd rebuilt
await_attempt || fail "the rebuilt instance lists no attempted delivery"
[ "$EVENT" = "$FIRST" ] || fail "the rebuilt instance made another event: $EVENT, was $FIRST"
[ "$(web "notification-deliveries?limit=10" | json 'len(d["deliveries"])')" = "$COUNT" ] || fail "duplicate deliveries after the rebuild"
await_delivery "$ENDS" "$DROPPED" || fail "the rebuilt instance forgot what the silence dropped"
ok "same delivery and attempts from object storage alone"

echo "ALL ALERT SMOKE CHECKS PASSED"
if [ "${HOLD:-0}" = 1 ]; then
  echo "holding: http://$WEB (password $PASS), alertd http://$ALERTD; interrupt to stop"
  wait
fi
