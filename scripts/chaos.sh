#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-deploy/docker-compose.yml}"
TARGET_SERVICE="${TARGET_SERVICE:-node3}"
SURVIVOR_URL="${SURVIVOR_URL:-http://127.0.0.1:8081}"
RECOVER_URL="${RECOVER_URL:-http://127.0.0.1:8083}"
KEYS="${KEYS:-40}"

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
  COMPOSE=(docker compose -f "$COMPOSE_FILE")
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE=(docker-compose -f "$COMPOSE_FILE")
else
  echo "chaos: neither 'docker compose' nor 'docker-compose' is available" >&2
  exit 1
fi

wait_health() {
  local url="$1"
  local attempts=30
  for ((i = 1; i <= attempts; i++)); do
    if curl -fsS "$url/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "chaos: timed out waiting for $url/health" >&2
  return 1
}

echo "chaos: waiting for cluster health..."
wait_health "http://127.0.0.1:8081"
wait_health "http://127.0.0.1:8082"
wait_health "http://127.0.0.1:8083"

acked_file="$(mktemp)"
trap 'rm -f "$acked_file"' EXIT

mid=$((KEYS / 2))
echo "chaos: writing $KEYS keys to $SURVIVOR_URL (killing $TARGET_SERVICE at key $mid)..."
for ((i = 0; i < KEYS; i++)); do
  if ((i == mid)); then
    echo "chaos: killing $TARGET_SERVICE mid-load..."
    "${COMPOSE[@]}" kill "$TARGET_SERVICE" >/dev/null
  fi
  key="chaos-$i"
  val="value-$i"
  code="$(curl -sS -o /dev/null -w "%{http_code}" -X PUT --data-binary "$val" "$SURVIVOR_URL/kv/$key")"
  if [[ "$code" == "204" ]]; then
    printf '%s=%s\n' "$key" "$val" >>"$acked_file"
  else
    echo "chaos: PUT $key returned HTTP $code" >&2
    exit 1
  fi
done

echo "chaos: verifying all acknowledged writes from $SURVIVOR_URL while $TARGET_SERVICE is down..."
while IFS='=' read -r key want; do
  got="$(curl -fsS "$SURVIVOR_URL/kv/$key")"
  if [[ "$got" != "$want" ]]; then
    echo "chaos: mismatch for $key on $SURVIVOR_URL: got '$got', want '$want'" >&2
    exit 1
  fi
done <"$acked_file"

echo "chaos: restarting $TARGET_SERVICE..."
"${COMPOSE[@]}" start "$TARGET_SERVICE" >/dev/null
wait_health "$RECOVER_URL"

echo "chaos: waiting for hinted handoff / ring convergence..."
for ((i = 1; i <= 40; i++)); do
  ring_json="$(curl -fsS "$SURVIVOR_URL/ring")"
  if grep -q '"pending_hints":0' <<<"$ring_json" && ! grep -q '"state":"down"' <<<"$ring_json"; then
    break
  fi
  sleep 0.25
done

echo "chaos: verifying converged writes on recovered node $RECOVER_URL..."
while IFS='=' read -r key want; do
  got="$(curl -fsS "$RECOVER_URL/kv/$key")"
  if [[ "$got" != "$want" ]]; then
    echo "chaos: mismatch for $key on $RECOVER_URL after recovery: got '$got', want '$want'" >&2
    exit 1
  fi
done <"$acked_file"

echo "chaos: PASS ($(wc -l <"$acked_file") acknowledged writes verified with 0 loss)"
