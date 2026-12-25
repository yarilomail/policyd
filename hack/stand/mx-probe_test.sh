#!/usr/bin/env bash
# Runs hack/stand/mx-probe.sh against a fake kubectl: no cluster.
#   bash hack/stand/mx-probe_test.sh
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
script=hack/stand/mx-probe.sh

fails=0
want() {
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', want '$3'"; fails=$((fails + 1)); fi
}

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin"
# The fake logs its arguments and the pod script, and answers like relay-mx:
# FAKE_RCPT is the reply to RCPT TO.
cat > "$tmp/bin/kubectl" << 'EOF2'
#!/usr/bin/env bash
printf '%s\n' "$@" > "$FAKE_DIR/args"
[ -n "${FAKE_NO_GREETING:-}" ] || printf '220 relay-mx ESMTP\r\n'
printf '250-relay-mx\r\n250-PIPELINING\r\n250 8BITMIME\r\n250 2.1.0 Ok\r\n'
printf '%s\r\n' "$FAKE_RCPT"
case "$FAKE_RCPT" in 250*) printf '354 End data\r\n250 2.0.0 Ok: queued\r\n' ;; *) printf '554 5.5.1 Error: no valid recipients\r\n' ;; esac
printf '221 2.0.0 Bye\r\n'
EOF2
chmod +x "$tmp/bin/kubectl"

run() { PATH="$tmp/bin:$PATH" FAKE_DIR="$tmp" bash "$script" "$@" > "$tmp/out" 2>&1 && echo 0 || echo $?; }

want "accepted, want 250" "$(FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m1)" 0
want "accepted, want 450" "$(FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 450 m1)" 1
want "limit, want 450" "$(FAKE_RCPT='450 4.7.1 <u40@d00001.test>: Recipient address rejected' run u40@d00001.test 450 m2)" 0
want "limit, want 250" "$(FAKE_RCPT='450 4.7.1 <u40@d00001.test>: Recipient address rejected' run u40@d00001.test 250 m2)" 1
want "reply line names the RCPT reply" "$(grep -c '^marker=m2 rcpt_reply=450 4.7.1' "$tmp/out")" 1
FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m3 > /dev/null
want "pod has the smoketest label" "$(grep -cx -- '--labels=job-name=smoketest' "$tmp/args")" 1
want "pod in yarilo-sb" "$(grep -cx yarilo-sb "$tmp/args")" 1
want "sender of the smoketest probe" "$(grep -c 'MAIL FROM:<proxy-probe@d00001.test>' "$tmp/args")" 1
want "outside client in the PROXY header" "$(grep -c 'PROXY TCP4 203.0.113.7 ' "$tmp/args")" 1
want "port 10025" "$(grep -c 'nc -w 20 relay-mx.yarilo-relay 10025' "$tmp/args")" 1
want "no password in the pod" "$(grep -ci 'AUTH\|pass' "$tmp/args" || true)" 0
want "code other than 250 or 450 refused" "$(run u2@d00001.test 550 m4)" 2
want "recipient without a domain refused" "$(run u2 250 m4)" 2
want "shell text in the recipient refused" "$(run 'u2@d00001.test;id' 250 m4)" 2
want "quote in the marker refused" "$(run u2@d00001.test 250 "m'4")" 2
want "no greeting: no guess" "$(FAKE_NO_GREETING=1 FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m5)" 3
want "no greeting: the 354 reply is not taken for RCPT" "$(grep -c 'rcpt_reply=354' "$tmp/out" || true)" 0
FAKE_RCPT='250 2.1.5 Ok' run u2@d00001.test 250 m6 > /dev/null
want "pod prints the replies from a file at the end" "$(grep -c 'nc -w 20 relay-mx.yarilo-relay 10025 > /tmp/replies' "$tmp/args")" 1

[ "$fails" -eq 0 ] || { echo "$fails mx-probe check(s) failed"; exit 1; }
