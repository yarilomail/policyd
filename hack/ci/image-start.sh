#!/usr/bin/env bash
# Starts the image the way the chart starts it: the command and the args of
# the container and its configuration file come from one `helm template`
# call; the file is the policyd.yaml of the rendered ConfigMap, mounted at
# the path the args name. The check passes when the process still runs and
# /healthz answers 200.
#
# Usage: bash hack/ci/image-start.sh <image> <redis addr>
#   e.g. bash hack/ci/image-start.sh policyd:ci redis://127.0.0.1:6379/0
# Needs docker, helm, yq and curl. The container uses the host network, so
# <redis addr> is as the host sees it.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

image=${1:?image}
redis=${2:?redis addr}
name=policyd-image-start
tries=30

tmp=$(mktemp -d)
cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$tmp"; }
trap cleanup EXIT

# The chart's defaults with the admin port off (it needs a certificate of the
# internal CA) and the Redis address of the job, which the chart requires.
# sql_driver stays empty, as in the defaults. No key is written by hand: the
# container reads the file the chart renders.
helm template t helm/ --set admin.enabled=false --set config.sql_driver= \
  --set-string config.redis_addr="$redis" > "$tmp/all.yaml"
yq 'select(.kind == "Deployment")' "$tmp/all.yaml" > "$tmp/deploy.yaml"
[ "$(yq 'select(.kind == "ConfigMap") | .metadata.name' "$tmp/all.yaml" | grep -c .)" -eq 1 ] ||
  { echo "FAIL: the chart renders not exactly one ConfigMap"; exit 1; }
yq -r 'select(.kind == "ConfigMap") | .data["policyd.yaml"]' "$tmp/all.yaml" > "$tmp/policyd.yaml"
[ -s "$tmp/policyd.yaml" ] && [ "$(cat "$tmp/policyd.yaml")" != null ] ||
  { echo "FAIL: the ConfigMap has no policyd.yaml"; exit 1; }
yq -o=json '.spec.template.spec.containers[0].command // []' "$tmp/deploy.yaml" > "$tmp/command.json"
yq -o=json '.spec.template.spec.containers[0].args // []' "$tmp/deploy.yaml" > "$tmp/args.json"
mapfile -t command < <(yq -r '.[]' "$tmp/command.json")
mapfile -t args < <(yq -r '.[]' "$tmp/args.json")
echo "chart command: ${command[*]:-(none, the image entrypoint)}"
echo "chart args:    ${args[*]:-(none)}"

# The configuration file is the value after -config in the args.
cfg=""
for i in "${!args[@]}"; do
  if [ "${args[$i]}" = "-config" ]; then cfg=${args[$((i + 1))]:-}; fi
done
[ -n "$cfg" ] || { echo "FAIL: the chart args name no -config file"; exit 1; }

# /healthz is on the metrics port of the chart, as the probes use it.
port=$(yq -r '.metrics_listen' "$tmp/policyd.yaml"); port=${port##*:}
[ -n "$port" ] || { echo "FAIL: the rendered config has no metrics_listen"; exit 1; }
metrics=127.0.0.1:$port
chmod a+r "$tmp/policyd.yaml"

run=(docker run -d --name "$name" --network host -v "$tmp/policyd.yaml:$cfg:ro")
if [ "${#command[@]}" -gt 0 ]; then run+=(--entrypoint "${command[0]}"); fi
run+=("$image")
if [ "${#command[@]}" -gt 1 ]; then run+=("${command[@]:1}"); fi
run+=("${args[@]}")
"${run[@]}" > /dev/null || { echo "FAIL: docker run"; exit 1; }

ok=0
for _ in $(seq "$tries"); do
  if [ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" != true ]; then break; fi
  if curl -fsS -o /dev/null "http://$metrics/healthz"; then ok=1; break; fi
  sleep 1
done
state=$(docker inspect -f '{{.State.Status}} exit={{.State.ExitCode}} {{.State.Error}}' "$name" 2>/dev/null || echo "no container")
if [ "$ok" -ne 1 ] || [ "$(docker inspect -f '{{.State.Running}}' "$name")" != true ]; then
  echo "FAIL: the container does not run with the chart's args: $state"
  docker logs "$name" 2>&1 | tail -20
  exit 1
fi
echo "ok   the container runs with the chart's args, /healthz answers 200 ($state)"
docker logs "$name" 2>&1 | head -3
