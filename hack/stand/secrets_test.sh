#!/usr/bin/env bash
# Runs hack/stand/secrets.sh against a fake kubectl: no cluster, no real value.
#   bash hack/stand/secrets_test.sh
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
script=hack/stand/secrets.sh

fails=0
want() {
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', want '$3'"; fails=$((fails + 1)); fi
}

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin" "$tmp/state"
# The fake keeps each Secret as <namespace>.<name>.json and logs every call.
# A plain apply adds the last-applied-configuration annotation, as kubectl
# does; a server-side apply does not.
cat > "$tmp/bin/kubectl" << 'EOF'
#!/usr/bin/env bash
S="$FAKE_STATE"
echo "$*" >> "$S/calls.log"
ns=""; if [ "$1" = "-n" ]; then ns=$2; shift 2; fi
case "$1" in
get)
  f="$S/$ns.$3.json"
  [ -f "$f" ] || { echo "Error from server (NotFound)" >&2; exit 1; }
  if [ "$5" = name ]; then echo "secret/$3"; else cat "$f"; fi ;;
apply)
  in=$(cat)
  [ -n "${FAKE_FAIL_APPLY:-}" ] && { echo "apply refused: $in" >&2; exit 1; }
  ann='{}'
  case " $* " in *" --server-side "*) ;; *) ann='{"kubectl.kubernetes.io/last-applied-configuration": "copy"}' ;; esac
  echo "$in" | jq -c --argjson ann "$ann" 'if .kind == "List" then .items[] else . end
    | .metadata.annotations = $ann
    | if .stringData then .data = (.stringData | map_values(@base64)) | del(.stringData) else . end' |
    while read -r o; do
      echo "$o" > "$S/$(echo "$o" | jq -r '.metadata.namespace + "." + .metadata.name').json"
    done ;;
esac
EOF
chmod +x "$tmp/bin/kubectl"

# Source values: each must never reach the output.
v1=redis-value-1; v2=sentinel-value-2; v3=token-value-3
seed() {
  rm -f "$tmp/state"/*
  jq -n --arg v "$(printf %s "$v1" | base64)" '{data: {"redis-password": $v}}' > "$tmp/state/redis.redis-password.json"
  jq -n --arg v "$(printf %s "$v2" | base64)" --arg u "$(printf sentinel | base64)" \
    '{data: {password: $v, user: $u}}' > "$tmp/state/redis.valkey-sentinel.json"
}
seed_token() { # [<release>]: the admin-port token Secret the chart makes
  jq -n --arg v "$(printf %s "$v3" | base64)" '{data: {token: $v}}' \
    > "$tmp/state/yarilo-relay.${1:-policyd}-policyd-api-token.json"
}
run() { PATH="$tmp/bin:$PATH" FAKE_STATE="$tmp/state" bash "$script" 2>&1; }
leaks() { # <output>: the source values, base64 forms included, found in it
  local o=$1 n=0 v
  for v in "$v1" "$v2" "$v3" "$(printf %s "$v1" | base64)" "$(printf %s "$v2" | base64)" "$(printf %s "$v3" | base64)"; do
    case "$o" in *"$v"*) n=$((n + 1)) ;; esac
  done
  local f="$tmp/state/yarilo-relay.policyd-sql.json"
  if [ -f "$f" ]; then
    v=$(jq -r '.data.dsn | @base64d | sub("^policyd:"; "") | sub("@.*"; "")' "$f")
    case "$o" in *"$v"*) n=$((n + 1)) ;; esac
  fi
  echo "$n"
}

# The script has no plain apply and no set -x.
want "no plain kubectl apply in the script" \
  "$(grep -E '^[^#"]*(^|[[:space:]|])(k|kubectl) apply' "$script" | grep -vc -- '--server-side' || true)" 0
want "no set -x" "$(grep -cE '^[[:space:]]*set -[a-z]*x' "$script" || true)" 0

seed
out=$(SENTINEL_SRC_KEY='' run || true)
want "several source keys: stops and names the keys only" "$(echo "$out" | tail -1)" \
  "FAIL: policyd-redis-sentinel-password: redis/valkey-sentinel has the keys password,user; name one in the environment"
want "several source keys: no value printed" "$(leaks "$out")" 0

seed
out=$(SENTINEL_SRC_KEY=password run || true)
want "first run: names and keys only" "$out" "yarilo-relay/policyd-redis-password: password
yarilo-relay/policyd-redis-sentinel-password: password
yarilo-relay/policyd-sql: dsn
db/policyd-db-user: password
yarilo-sb/policyd-admin-token: skipped, yarilo-relay/policyd-policyd-api-token not found; install policyd, then run again
no last-applied-configuration annotation on the four Secrets"
want "first run: no value printed" "$(leaks "$out")" 0
want "no token source: no copy made" "$([ -f "$tmp/state/yarilo-sb.policyd-admin-token.json" ] && echo yes || echo no)" no
want "every apply is server-side" "$(grep -E '(^| )apply ' "$tmp/state/calls.log" | grep -vc -- '--server-side' || true)" 0
want "the copy keeps the value" "$(jq -r '.data.password | @base64d' "$tmp/state/yarilo-relay.policyd-redis-sentinel-password.json")" "$v2"
want "one password for the DSN and the user" \
  "$(jq -r '.data.dsn | @base64d | sub("^policyd:"; "") | sub("@.*"; "")' "$tmp/state/yarilo-relay.policyd-sql.json")" \
  "$(jq -r '.data.password | @base64d' "$tmp/state/db.policyd-db-user.json")"
want "the DSN names the stand database" \
  "$(jq -r '.data.dsn | @base64d | sub("^[^@]*"; "")' "$tmp/state/yarilo-relay.policyd-sql.json")" \
  "@tcp(mysql.db.svc.cluster.local:3306)/yarilo"
pw=$(jq -r '.data.password' "$tmp/state/db.policyd-db-user.json")

out=$(SENTINEL_SRC_KEY=password run || true)
want "second run keeps the database password" "$(jq -r '.data.password' "$tmp/state/db.policyd-db-user.json")" "$pw"
want "second run says kept" "$(echo "$out" | grep -c '(kept)')" 2

seed_token
out=$(SENTINEL_SRC_KEY=password run || true)
want "after the install: the token is copied" "$(echo "$out" | tail -2)" "yarilo-sb/policyd-admin-token: token
no last-applied-configuration annotation on the five Secrets"
want "after the install: no value printed" "$(leaks "$out")" 0
want "the token copy keeps the value" "$(jq -r '.data.token | @base64d' "$tmp/state/yarilo-sb.policyd-admin-token.json")" "$v3"
want "the token copy has only the key token" "$(jq -r '.data | keys | join(",")' "$tmp/state/yarilo-sb.policyd-admin-token.json")" token
want "the token copy is server-side" "$(grep -E '(^| )apply ' "$tmp/state/calls.log" | grep -vc -- '--server-side' || true)" 0
want "after the install: the database password is kept" "$(jq -r '.data.password' "$tmp/state/db.policyd-db-user.json")" "$pw"

# A copy left with the annotation while its source is gone: still checked.
jq '.metadata.annotations = {"kubectl.kubernetes.io/last-applied-configuration": "copy"}' \
  "$tmp/state/yarilo-sb.policyd-admin-token.json" > "$tmp/x" && mv "$tmp/x" "$tmp/state/yarilo-sb.policyd-admin-token.json"
rm "$tmp/state/yarilo-relay.policyd-policyd-api-token.json"
out=$(SENTINEL_SRC_KEY=password run || true)
want "old token copy with the annotation: stops" "$(echo "$out" | tail -1)" \
  "FAIL: yarilo-sb/policyd-admin-token: has the last-applied-configuration annotation"

rm "$tmp/state/db.policyd-db-user.json"
out=$(SENTINEL_SRC_KEY=password run || true)
want "only one database Secret: stops" "$(echo "$out" | tail -1)" \
  "FAIL: policyd-sql and db/policyd-db-user: only one exists; remove it to make both again"

seed
out=$(SENTINEL_SRC_KEY=password FAKE_FAIL_APPLY=1 run || true)
want "apply refused: names the step" "$(echo "$out" | tail -1)" "FAIL: policyd-redis-password: kubectl apply"
want "apply refused: its input is not printed" "$(leaks "$out")" 0

seed
seed_token other
out=$(RELEASE=other SENTINEL_SRC_KEY=password run || true)
want "RELEASE names the token source" "$(echo "$out" | grep -c '^yarilo-sb/policyd-admin-token: token$')" 1

seed
jq -n --arg v "$(printf %s "$v3" | base64)" '{data: {other: $v}}' > "$tmp/state/yarilo-relay.policyd-policyd-api-token.json"
out=$(SENTINEL_SRC_KEY=password run || true)
want "token source without the key token: stops" "$(echo "$out" | tail -1)" \
  "FAIL: policyd-admin-token: yarilo-relay/policyd-policyd-api-token has no key token"
want "token source without the key token: no value printed" "$(leaks "$out")" 0

seed
SENTINEL_SRC_KEY=password run > /dev/null || true
jq '.metadata.annotations = {"kubectl.kubernetes.io/last-applied-configuration": "copy"}' \
  "$tmp/state/yarilo-relay.policyd-sql.json" > "$tmp/x" && mv "$tmp/x" "$tmp/state/yarilo-relay.policyd-sql.json"
out=$(SENTINEL_SRC_KEY=password run || true)
want "annotation found: stops" "$(echo "$out" | tail -1)" \
  "FAIL: yarilo-relay/policyd-sql: has the last-applied-configuration annotation"

[ "$fails" -eq 0 ] || { echo "$fails check(s) failed"; exit 1; }
