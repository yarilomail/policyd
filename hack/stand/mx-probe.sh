#!/usr/bin/env bash
# Sends one test letter to relay-mx on the stand, the way the smoketest job
# does: port 10025 with a PROXY header that names an outside client
# (203.0.113.7, RFC 5737), so the letter does not match mynetworks and goes
# through the receive hook of policyd.
#
# The sender is proxy-probe@<domain of the recipient>, the address of the
# smoketest probe: a bounce stays on the stand.
#
# The letter goes from a short-lived pod in yarilo-sb with the label
# job-name=smoketest, because the NetworkPolicy of relay-mx lets only such
# pods reach 10024 and 10025.
#
# Usage:
#   KUBECONFIG=<kubeconfig of the stand> bash hack/stand/mx-probe.sh <recipient> <expected RCPT code> [marker]
#
# The script prints the SMTP replies and exits:
#   0  the reply to RCPT TO starts with the expected code (250 or 450) and,
#      for 250, the reply after the message starts with 250
#   1  the reply to RCPT TO does not start with the expected code
#   2  a wrong argument
#   3  the transcript does not start with the 220 greeting
#   4  RCPT TO got 250, but the letter was not taken: the reply after the
#      message is not 250, or there is none
#   5  the pod did not end in PROBE_POD_WAIT seconds (default 180), or its
#      log could not be read
# No password or Secret is used.
#
# The pod talks to relay-mx as a client that waits: it sends each command
# only after the final reply to the command before it is in. A slow reply
# (policyd that waits for Redis) then does not make pipelined commands. The
# wait for one reply is PROBE_REPLY_WAIT seconds (default 30), above the 10 s
# of the policy hook.
#
# The script does not attach to the pod: a pod that ends before kubectl
# attaches loses its output. It starts the pod, waits until the pod ends,
# reads its log and deletes it. The pod is deleted also when a step fails.
set -euo pipefail

rcpt=${1:?recipient}
want=${2:?expected RCPT code}
marker=${3:-pd-mx-$(date -u +%Y%m%dT%H%M%S)}
case "$want" in 250|450) ;; *) echo "expected code must be 250 or 450" >&2; exit 2 ;; esac
case "$rcpt" in *@*) ;; *) echo "recipient needs a domain" >&2; exit 2 ;; esac
case "$rcpt$marker" in *[!A-Za-z0-9@._-]*) echo "only A-Z a-z 0-9 @ . _ - in recipient and marker" >&2; exit 2 ;; esac
wait_s=${PROBE_REPLY_WAIT:-30}
case "$wait_s" in ''|*[!0-9]*|0) echo "PROBE_REPLY_WAIT must be a whole number of seconds above 0" >&2; exit 2 ;; esac
pod_wait=${PROBE_POD_WAIT:-180}
case "$pod_wait" in ''|*[!0-9]*|0) echo "PROBE_POD_WAIT must be a whole number of seconds above 0" >&2; exit 2 ;; esac

ns=${PROBE_NS:-yarilo-sb}
host=${MX_HOST:-relay-mx.yarilo-relay}
port=${MX_PORT:-10025}
image=${PROBE_IMAGE:-alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e}
from="proxy-probe@${rcpt#*@}"
pod="mx-probe-$(date +%s)"

# The pod script. Its values come in the environment of the pod, not in its
# text. nc reads the commands from a FIFO and writes the replies to a file;
# reply waits until the file holds one more final reply line.
# shellcheck disable=SC2016 # expanded in the pod, not here
script='
d=$(mktemp -d)
mkfifo "$d/in"
: > "$d/replies"
nc -w "$WAIT" "$HOST" "$PORT" < "$d/in" > "$d/replies" &
exec 3> "$d/in"
n=0
R=
reply() {
  n=$((n + 1)); i=0
  while [ "$(grep -cE "^[0-9]{3} " "$d/replies")" -lt "$n" ]; do
    i=$((i + 1)); [ "$i" -le $((WAIT * 5)) ] || { R=; return 1; }
    sleep 0.2
  done
  R=$(grep -E "^[0-9]{3} " "$d/replies" | sed -n "${n}p")
}
send() { printf "%s\r\n" "$1" >&3; }
talk() {
  send "PROXY TCP4 203.0.113.7 0.0.0.0 12345 $PORT"
  reply || return 0
  case "$R" in 220*) ;; *) return 0 ;; esac
  send "EHLO mx-probe.invalid"; reply || return 0
  send "MAIL FROM:<$FROM>"; reply || return 0
  send "RCPT TO:<$RCPT>"; reply || return 0
  case "$R" in
  250*)
    send DATA; reply || return 0
    case "$R" in 354*) ;; *) return 0 ;; esac
    printf "Subject: %s\r\nFrom: <%s>\r\nTo: <%s>\r\n\r\n%s\r\n.\r\n" "$MARKER" "$FROM" "$RCPT" "$MARKER" >&3
    reply || return 0 ;;
  esac
  send QUIT; reply || true
}
talk
exec 3>&-
wait
cat "$d/replies"
'

# shellcheck disable=SC2329 # called by the trap
cleanup() { kubectl -n "$ns" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT

kubectl -n "$ns" run "$pod" --restart=Never --quiet \
	--labels=job-name=smoketest --image="$image" \
	--env="HOST=$host" --env="PORT=$port" --env="WAIT=$wait_s" \
	--env="FROM=$from" --env="RCPT=$rcpt" --env="MARKER=$marker" \
	--command -- sh -c "$script" </dev/null >/dev/null

# Wait for the pod to end: Succeeded or Failed.
phase=
for _ in $(seq "$pod_wait"); do
	phase=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.status.phase}' </dev/null 2>/dev/null || true)
	case "$phase" in Succeeded|Failed) break ;; esac
	sleep 1
done
case "$phase" in
Succeeded|Failed) ;;
*) echo "marker=$marker rcpt_reply=none: pod $pod did not end in ${pod_wait}s (phase ${phase:-unknown})"; exit 5 ;;
esac
if ! out=$(kubectl -n "$ns" logs "$pod" </dev/null 2>/dev/null); then
	echo "marker=$marker rcpt_reply=none: the log of pod $pod could not be read"; exit 5
fi
printf '%s\n' "$out" | tr -d '\r'

# Final reply lines in order: greeting, EHLO, MAIL, RCPT, DATA, after the
# message. Without the greeting first the count is off, and the script does
# not guess.
finals=$(printf '%s\n' "$out" | tr -d '\r' | grep -E '^[0-9]{3} ' || true)
case "$(printf '%s\n' "$finals" | sed -n 1p)" in
220\ *) ;;
*) echo "marker=$marker rcpt_reply=none: transcript does not start with the 220 greeting"; exit 3 ;;
esac
rcpt_reply=$(printf '%s\n' "$finals" | sed -n 4p)
data_reply=none
case "$(printf '%s\n' "$finals" | sed -n 5p)" in 354\ *) data_reply=$(printf '%s\n' "$finals" | sed -n 6p) ;; esac
echo "marker=$marker rcpt_reply=${rcpt_reply:-none} data_reply=${data_reply:-none}"
case "$rcpt_reply" in "$want "*) ;; *) exit 1 ;; esac
[ "$want" = 450 ] && exit 0
case "$data_reply" in 250\ *) exit 0 ;; *) exit 4 ;; esac
