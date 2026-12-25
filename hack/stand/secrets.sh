#!/usr/bin/env bash
# Makes the three Secrets of policyd on the stand, in yarilo-relay:
#   policyd-redis-password           key password  copy of the Redis password (redis/redis-password)
#   policyd-redis-sentinel-password  key password  copy of the Sentinel password (redis/valkey-sentinel)
#   policyd-sql                      key dsn       DSN of the read-only database user policyd
# and, for the step in yarilo that creates that user:
#   db/policyd-db-user               key password  the password of the database user policyd
# and, for yarctl policyd in yarilo:
#   yarilo-sb/policyd-admin-token    key token     copy of the admin-port token (yarilo-relay/<release>-policyd-api-token)
#
# The chart makes the admin-port token when policyd is installed. Before that,
# the script skips the copy and says so; run it again after the install.
#
# No value is on the screen, in an argument, in the shell history, in a log or
# in a file: each value goes in a pipe from one command to the next, and the
# script prints only the names of the Secrets and their keys. When a step
# fails, the script prints the name of the step, never the input or the
# error text of the command.
#
# The password of the database user is made once. When policyd-sql and
# db/policyd-db-user exist, the script keeps them; when only one of them
# exists, it stops.
#
# Usage:
#   KUBECONFIG=<kubeconfig of the stand> bash hack/stand/secrets.sh
#
# A source Secret with more than one key needs the key named:
#   REDIS_SRC_KEY=<key> SENTINEL_SRC_KEY=<key>
# A release of policyd with a name other than policyd:
#   RELEASE=<release name>
#
# The Secrets are applied server-side: no last-applied-configuration
# annotation, which would hold a copy of the value. At the end the script reads
# the annotation names (never the values) of the five Secrets and stops when
# one has it.
#
# Needs kubectl, jq and openssl.
set -euo pipefail

NS=yarilo-relay
DB_NS=db
CLIENT_NS=yarilo-sb
TOKEN_SRC="${RELEASE:-policyd}-policyd-api-token"
DSN_HOST="mysql.db.svc.cluster.local:3306"
DSN_DB=yarilo

fail() { echo "FAIL: $*" >&2; exit 1; }
k() { kubectl "$@"; }

# exists <namespace> <name>: true when the Secret exists. Reads only its name.
exists() { k -n "$1" get secret "$2" -o name >/dev/null 2>&1; }

# keys_of <namespace> <name>: the key names of a Secret, comma-joined. No value.
keys_of() {
  k -n "$1" get secret "$2" -o json 2>/dev/null | jq -r '.data // {} | keys | join(",")' 2>/dev/null
}

# copy <src namespace> <src name> <src key or empty> <dst namespace> <dst name>
# <dst key>: the value of the source key goes to <dst namespace>/<dst name>,
# key <dst key>.
copy() {
  local sns=$1 sname=$2 skey=$3 dns=$4 dname=$5 dkey=$6 keys
  exists "$sns" "$sname" || fail "$dname: source Secret $sns/$sname not found"
  keys=$(keys_of "$sns" "$sname") || fail "$dname: cannot read the key names of $sns/$sname"
  if [ -z "$skey" ]; then
    case "$keys" in
      *,*) fail "$dname: $sns/$sname has the keys $keys; name one in the environment" ;;
      "") fail "$dname: $sns/$sname has no key" ;;
      *) skey=$keys ;;
    esac
  fi
  case ",$keys," in *",$skey,"*) ;; *) fail "$dname: $sns/$sname has no key $skey" ;; esac
  set +e
  k -n "$sns" get secret "$sname" -o json 2>/dev/null |
    jq --arg key "$skey" --arg name "$dname" --arg ns "$dns" --arg dkey "$dkey" \
      '{apiVersion: "v1", kind: "Secret", type: "Opaque",
        metadata: {name: $name, namespace: $ns, labels: {"app.kubernetes.io/part-of": "policyd"}},
        data: {($dkey): .data[$key]}}' 2>/dev/null |
    k apply --server-side --field-manager=policyd-stand-secrets -f - >/dev/null 2>&1
  local st=("${PIPESTATUS[@]}")
  set -e
  [ "${st[0]}" -eq 0 ] || fail "$dname: reading $sns/$sname"
  [ "${st[1]}" -eq 0 ] || fail "$dname: building the Secret"
  [ "${st[2]}" -eq 0 ] || fail "$dname: kubectl apply"
  echo "$dns/$dname: $dkey"
}

copy redis redis-password "${REDIS_SRC_KEY:-}" "$NS" policyd-redis-password password
copy redis valkey-sentinel "${SENTINEL_SRC_KEY:-}" "$NS" policyd-redis-sentinel-password password

# no_last_applied <namespace> <name>: stops when the Secret has the
# last-applied-configuration annotation. Reads the annotation names only.
no_last_applied() {
  local names
  names=$(k -n "$1" get secret "$2" -o json 2>/dev/null | jq -r '.metadata.annotations // {} | keys | join(",")' 2>/dev/null) ||
    fail "$1/$2: cannot read the annotation names"
  case ",$names," in
    *",kubectl.kubernetes.io/last-applied-configuration,"*) fail "$1/$2: has the last-applied-configuration annotation" ;;
  esac
}
check_all() {
  no_last_applied "$NS" policyd-redis-password
  no_last_applied "$NS" policyd-redis-sentinel-password
  no_last_applied "$NS" policyd-sql
  no_last_applied "$DB_NS" policyd-db-user
  if exists "$CLIENT_NS" policyd-admin-token; then
    no_last_applied "$CLIENT_NS" policyd-admin-token
    echo "no last-applied-configuration annotation on the five Secrets"
  else
    echo "no last-applied-configuration annotation on the four Secrets"
  fi
}

# The copy of the admin-port token. The source exists after policyd is installed.
copy_token() {
  if ! exists "$NS" "$TOKEN_SRC"; then
    echo "$CLIENT_NS/policyd-admin-token: skipped, $NS/$TOKEN_SRC not found; install policyd, then run again"
    return
  fi
  copy "$NS" "$TOKEN_SRC" token "$CLIENT_NS" policyd-admin-token token
}

# The database user: one password for both Secrets, made once.
have_dsn=0; have_user=0
exists "$NS" policyd-sql && have_dsn=1
exists "$DB_NS" policyd-db-user && have_user=1
if [ "$have_dsn" -eq 1 ] && [ "$have_user" -eq 1 ]; then
  echo "$NS/policyd-sql: dsn (kept)"
  echo "$DB_NS/policyd-db-user: password (kept)"
  copy_token
  check_all
  exit 0
fi
[ "$have_dsn" -eq 0 ] && [ "$have_user" -eq 0 ] ||
  fail "policyd-sql and $DB_NS/policyd-db-user: only one exists; remove it to make both again"

set +e
openssl rand -hex 24 2>/dev/null |
  jq -R --arg ns "$NS" --arg dbns "$DB_NS" --arg host "$DSN_HOST" --arg db "$DSN_DB" \
    '{apiVersion: "v1", kind: "List", items: [
       {apiVersion: "v1", kind: "Secret", type: "Opaque",
        metadata: {name: "policyd-sql", namespace: $ns, labels: {"app.kubernetes.io/part-of": "policyd"}},
        stringData: {dsn: ("policyd:" + . + "@tcp(" + $host + ")/" + $db)}},
       {apiVersion: "v1", kind: "Secret", type: "Opaque",
        metadata: {name: "policyd-db-user", namespace: $dbns, labels: {"app.kubernetes.io/part-of": "policyd"}},
        stringData: {password: .}}]}' 2>/dev/null |
  k apply --server-side --field-manager=policyd-stand-secrets -f - >/dev/null 2>&1
st=("${PIPESTATUS[@]}")
set -e
[ "${st[0]}" -eq 0 ] || fail "policyd-sql: making the password"
[ "${st[1]}" -eq 0 ] || fail "policyd-sql: building the Secrets"
[ "${st[2]}" -eq 0 ] || fail "policyd-sql: kubectl apply"
echo "$NS/policyd-sql: dsn"
echo "$DB_NS/policyd-db-user: password"
copy_token
check_all
