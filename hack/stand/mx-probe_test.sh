#!/usr/bin/env bash
# Runs hack/stand/mx-probe.sh against a fake kubectl: no cluster. The fake
# runs the pod script here, with a fake nc that answers like relay-mx.
#   bash hack/stand/mx-probe_test.sh
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
script=hack/stand/mx-probe.sh

fails=0
want() {
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', want '$3'"; fails=$((fails + 1)); fi
}

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin" "$tmp/pod"
# The fake kubectl keeps a pod as files. run logs its arguments and starts
# the pod script here, in the background, with each --env in its
# environment and the fake nc first in PATH; get gives the phase, logs the
# output, delete records the deletion. FAKE_POD_HANGS: the pod never ends.
# FAKE_NO_LOGS: logs fails.
cat > "$tmp/bin/kubectl" << 'EOF2'
#!/usr/bin/env bash
P="$FAKE_DIR/podstate"
all=("$@")
[ "$1" = -n ] && shift 2
sub=$1
case "$sub" in
run)
  printf '%s\n' "${all[@]}" > "$FAKE_DIR/args"
  envs=()
  while [ $# -gt 0 ]; do
    case "$1" in
    --env=*) envs+=("${1#--env=}") ;;
    -c) shift; break ;;
    esac
    shift
  done
  mkdir -p "$P"
  [ -n "${FAKE_POD_HANGS:-}" ] && exit 0
  ( env "${envs[@]}" PATH="$FAKE_DIR/pod:$PATH" sh -c "$1" > "$P/log" 2>&1; echo $? > "$P/rc" ) > /dev/null 2>&1 &
  ;;
get)
  if [ -f "$P/rc" ]; then
    [ "$(cat "$P/rc")" = 0 ] && echo Succeeded || echo Failed
  elif [ -n "${FAKE_POD_HANGS:-}" ]; then echo Pending
  else echo Running
  fi ;;
logs)
  [ -n "${FAKE_NO_LOGS:-}" ] && { echo "error: no log" >&2; exit 1; }
  cat "$P/log" ;;
delete)
  echo "$*" >> "$FAKE_DIR/deletes"
  rm -rf "$P" ;;
esac
EOF2
# The fake nc is relay-mx on 10025. It waits for the PROXY header, then
# greets. FAKE_RCPT is the reply to RCPT TO, after FAKE_RCPT_DELAY seconds.
# A command that comes before the reply to the one before it gets the
# protocol synchronization error, and the connection ends. FAKE_DATA is the
# reply after the message; with FAKE_NO_DATA_REPLY there is none.
cat > "$tmp/pod/nc" << 'EOF2'
#!/usr/bin/env bash
printf '%s\n' "$@" > "$FAKE_DIR/nc-args"
say() { printf '%s\r\n' "$1"; }
sync_error() { say "554 5.5.0 Error: SMTP protocol synchronization"; echo sync >> "$FAKE_DIR/events"; exit 0; }
# A line that is already waiting after the slow RCPT reply came before the
# reply. read -t 1, not -t 0: bash 3.2 has no zero timeout.
early() { IFS= read -r -t 1 _ && sync_error; return 0; }
IFS= read -r l
printf '%s\n' "${l%$'\r'}" >> "$FAKE_DIR/lines"
[ -n "${FAKE_NO_GREETING:-}" ] && { sleep 1; exit 0; }
say "220 relay-mx ESMTP"
while IFS= read -r l; do
  l=${l%$'\r'}
  printf '%s\n' "$l" >> "$FAKE_DIR/lines"
  case "$l" in
  EHLO*) say "250-relay-mx"; say "250 8BITMIME" ;;
  MAIL*) say "250 2.1.0 Ok" ;;
  RCPT*) sleep "${FAKE_RCPT_DELAY:-0}"; early; say "$FAKE_RCPT" ;;
  DATA)
    case "$FAKE_RCPT" in
    250*)
      say "354 End data with <CR><LF>.<CR><LF>"
      while IFS= read -r b; do b=${b%$'\r'}; [ "$b" = . ] && break; done
      [ -n "${FAKE_NO_DATA_REPLY:-}" ] && { sleep 3; exit 0; }
      say "${FAKE_DATA:-250 2.0.0 Ok: queued as ABC123}" ;;
    *) say "554 5.5.1 Error: no valid recipients" ;;
    esac ;;
  QUIT) say "221 2.0.0 Bye"; exit 0 ;;
  esac
done
EOF2
chmod +x "$tmp/bin/kubectl" "$tmp/pod/nc"

run() {
  rm -rf "$tmp/events" "$tmp/lines" "$tmp/deletes" "$tmp/podstate"
  PATH="$tmp/bin:$PATH" FAKE_DIR="$tmp" PROBE_REPLY_WAIT="${WAIT:-5}" bash "$script" "$@" > "$tmp/out" 2>&1 && echo 0 || echo $?
}

want "accepted, want 250" "$(FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m1)" 0
want "the reply line names RCPT and the reply after the message" "$(grep -c '^marker=m1 rcpt_reply=250 2.1.5 Ok data_reply=250 2.0.0 Ok: queued as ABC123$' "$tmp/out")" 1
want "accepted, want 450" "$(FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 450 m1)" 1
want "limit, want 450" "$(FAKE_RCPT='450 4.7.1 <u40@d00001.test>: Recipient address rejected' run u40@d00001.test 450 m2)" 0
want "limit: no DATA after a 450" "$(grep -c '^DATA$' "$tmp/lines" || true)" 0
want "limit, want 250" "$(FAKE_RCPT='450 4.7.1 <u40@d00001.test>: Recipient address rejected' run u40@d00001.test 250 m2)" 1
want "reply line names the RCPT reply" "$(grep -c '^marker=m2 rcpt_reply=450 4.7.1' "$tmp/out")" 1

# A slow RCPT reply, as policyd that waits for Redis: the probe waits, sends
# DATA after the reply, and the letter is taken.
want "slow RCPT: the letter is taken" "$(FAKE_RCPT_DELAY=3 FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m7)" 0
want "slow RCPT: no synchronization error" "$(cat "$tmp/events" 2>/dev/null | grep -c sync || true)" 0
want "slow RCPT: every command after its reply" "$(tr '\n' ' ' < "$tmp/lines")" \
  "PROXY TCP4 203.0.113.7 0.0.0.0 12345 10025 EHLO mx-probe.invalid MAIL FROM:<proxy-probe@d00001.test> RCPT TO:<u2@d00001.test> DATA QUIT "

# RCPT 250 but the letter is not taken: a non-zero exit.
want "letter refused after DATA: exit 4" "$(FAKE_DATA='451 4.3.0 Error: queue file write error' FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m8)" 4
want "letter refused after DATA: the reply is named" "$(grep -c 'data_reply=451 4.3.0' "$tmp/out")" 1
want "no reply after the message: exit 4" "$(WAIT=1 FAKE_NO_DATA_REPLY=1 FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m9)" 4

FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m3 > /dev/null
want "pod has the smoketest label" "$(grep -cx -- '--labels=job-name=smoketest' "$tmp/args")" 1
want "pod in yarilo-sb" "$(grep -cx yarilo-sb "$tmp/args")" 1
want "sender of the smoketest probe" "$(grep -cx -- '--env=FROM=proxy-probe@d00001.test' "$tmp/args")" 1
want "sender in MAIL FROM" "$(grep -cx 'MAIL FROM:<proxy-probe@d00001.test>' "$tmp/lines")" 1
want "outside client in the PROXY header" "$(grep -c '^PROXY TCP4 203.0.113.7 ' "$tmp/lines")" 1
want "relay-mx port 10025" "$(tr '\n' ' ' < "$tmp/nc-args")" "-w 5 relay-mx.yarilo-relay 10025 "
want "values in the environment, not in the pod script" "$(grep -c 'u2@d00001.test\|proxy-probe' <(sed -n '/^sh$/,$p' "$tmp/args") || true)" 0
want "no password in the pod" "$(grep -ci 'AUTH\|pass' "$tmp/args" || true)" 0
want "code other than 250 or 450 refused" "$(run u2@d00001.test 550 m4)" 2
want "recipient without a domain refused" "$(run u2 250 m4)" 2
want "shell text in the recipient refused" "$(run 'u2@d00001.test;id' 250 m4)" 2
want "quote in the marker refused" "$(run u2@d00001.test 250 "m'4")" 2
want "reply wait 0 refused" "$(WAIT=0 run u2@d00001.test 250 m4)" 2
want "no greeting: no guess" "$(WAIT=1 FAKE_NO_GREETING=1 FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m5)" 3
want "no greeting: no command after the PROXY header" "$(wc -l < "$tmp/lines" | tr -d ' ')" 1

# The pod is never attached to: its output comes from its log after it ends,
# also when it ends at once. It is deleted on every way out.
FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m10 > /dev/null
want "no attach and no --rm: the pod is started on its own" "$(grep -cxE -- '-i|--rm|--stdin|--attach' "$tmp/args" || true)" 0
want "the transcript comes from the log" "$(grep -c '^marker=m10 rcpt_reply=250 2.1.5 Ok data_reply=250' "$tmp/out")" 1
want "pod deleted after success" "$(grep -c '^delete pod mx-probe-' "$tmp/deletes")" 1
want "pod deleted after exit 1" "$(FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 450 m11; grep -c '^delete pod' "$tmp/deletes")" "1
1"
want "pod deleted after exit 4" "$(FAKE_DATA='451 4.3.0 no' FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m12; grep -c '^delete pod' "$tmp/deletes")" "4
1"
want "pod that never ends: exit 5" "$(PROBE_POD_WAIT=2 FAKE_POD_HANGS=1 FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m13)" 5
want "pod that never ends: deleted" "$(grep -c '^delete pod' "$tmp/deletes")" 1
want "pod that never ends: the reason is named" "$(grep -c 'did not end in 2s (phase Pending)' "$tmp/out")" 1
want "log not readable: exit 5" "$(FAKE_NO_LOGS=1 FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m14)" 5
want "log not readable: deleted" "$(grep -c '^delete pod' "$tmp/deletes")" 1
want "pod wait 0 refused" "$(PROBE_POD_WAIT=0 run u2@d00001.test 250 m4)" 2

[ "$fails" -eq 0 ] || { echo "$fails mx-probe check(s) failed"; exit 1; }
