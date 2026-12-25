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
# The script prints the SMTP replies and exits 0 when the reply to RCPT TO
# starts with the expected code (250 or 450), 1 when it does not, 2 on a wrong
# argument and 3 when the transcript does not start with the 220 greeting. No
# password or Secret is used.
#
# kubectl run -i attaches to the pod after it starts, and output written
# before that is lost. So the pod writes the replies to a file and prints the
# file at the end, when kubectl is attached.
set -euo pipefail

rcpt=${1:?recipient}
want=${2:?expected RCPT code}
marker=${3:-pd-mx-$(date -u +%Y%m%dT%H%M%S)}
case "$want" in 250|450) ;; *) echo "expected code must be 250 or 450" >&2; exit 2 ;; esac
case "$rcpt" in *@*) ;; *) echo "recipient needs a domain" >&2; exit 2 ;; esac
case "$rcpt$marker" in *[!A-Za-z0-9@._-]*) echo "only A-Z a-z 0-9 @ . _ - in recipient and marker" >&2; exit 2 ;; esac

ns=${PROBE_NS:-yarilo-sb}
host=${MX_HOST:-relay-mx.yarilo-relay}
port=${MX_PORT:-10025}
image=${PROBE_IMAGE:-alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e}
from="proxy-probe@${rcpt#*@}"
pod="mx-probe-$(date +%s)"

# One SMTP line at a time, with a pause, so the server never sees
# pipelined commands before its greeting.
script=$(cat <<EOF
set -e
{
  sleep 1; printf 'PROXY TCP4 203.0.113.7 0.0.0.0 12345 $port\r\n'
  sleep 1; printf 'EHLO mx-probe.invalid\r\n'
  sleep 1; printf 'MAIL FROM:<$from>\r\n'
  sleep 1; printf 'RCPT TO:<$rcpt>\r\n'
  sleep 1; printf 'DATA\r\n'
  sleep 1; printf 'Subject: $marker\r\nFrom: <$from>\r\nTo: <$rcpt>\r\n\r\n$marker\r\n.\r\n'
  sleep 2; printf 'QUIT\r\n'
  sleep 1
} | nc -w 20 $host $port > /tmp/replies || true
cat /tmp/replies
EOF
)

out=$(kubectl -n "$ns" run "$pod" --rm -i --restart=Never --quiet \
	--labels=job-name=smoketest --image="$image" \
	--command -- sh -c "$script" </dev/null) || true
printf '%s\n' "$out" | tr -d '\r'

# Final reply lines in order: greeting, EHLO, MAIL, RCPT, ... Without the
# greeting first the count is off, and the script does not guess.
finals=$(printf '%s\n' "$out" | tr -d '\r' | grep -E '^[0-9]{3} ' || true)
case "$(printf '%s\n' "$finals" | sed -n 1p)" in
220\ *) ;;
*) echo "marker=$marker rcpt_reply=none: transcript does not start with the 220 greeting"; exit 3 ;;
esac
rcpt_reply=$(printf '%s\n' "$finals" | sed -n 4p)
echo "marker=$marker rcpt_reply=${rcpt_reply:-none}"
case "$rcpt_reply" in "$want "*) exit 0 ;; *) exit 1 ;; esac
