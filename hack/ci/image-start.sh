#!/usr/bin/env bash
# Starts the image the way the chart starts it: the command and the args of
# the container come from `helm template`, the configuration is a minimal one
# at the path the args name. The check passes when the process still runs and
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
metrics=127.0.0.1:18081
tries=30

tmp=$(mktemp -d)
cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$tmp"; }
trap cleanup EXIT

# The chart's defaults with the two values it cannot render without; the
# admin port is off, since it needs a certificate of the internal CA.
helm template t helm/ --show-only templates/deployment.yaml \
  --set admin.enabled=false --set-string config.redis_addr="$redis" > "$tmp/deploy.yaml"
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

mkdir -p "$tmp/cfg"
cat > "$tmp/cfg/$(basename "$cfg")" << EOF
listen: "127.0.0.1:18341"
metrics_listen: "$metrics"
admin_listen: ""
key_prefix: "ci:policyd:"
redis_addr: "$redis"
EOF
chmod -R a+rX "$tmp/cfg"

run=(docker run -d --name "$name" --network host -v "$tmp/cfg:$(dirname "$cfg"):ro")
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
