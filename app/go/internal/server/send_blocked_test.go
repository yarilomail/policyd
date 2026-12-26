package server

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/yarilomail/policyd/internal/limits"
)

const blockedAction = "554 5.7.1 Sending is disabled for this mailbox, contact the administrator"

// A blocked mailbox gets send_blocked_action at RCPT and at the end of the
// message, before the limits and without a call to Redis: the block holds
// with Redis away and wins over policyd_enabled = 0.
func TestBlockedMailboxIsRefusedBeforeTheLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  limits.Row
		cerr error
	}{
		{"blocked", limits.Row{Enabled: setv(1), SendMailbox: setv(100), SendBlocked: setv(1)}, nil},
		{"any number blocks", limits.Row{Enabled: setv(1), SendBlocked: setv(7)}, nil},
		{"outside the limits", limits.Row{Enabled: setv(0), SendBlocked: setv(1)}, nil},
		{"redis away", limits.Row{Enabled: setv(1), SendMailbox: setv(100), SendBlocked: setv(1)}, errors.New("redis down")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeCounter{err: tc.cerr}
			h, m, lb := sqlHandler(t, "", fakeSource{row: tc.row}, fc)
			var cs connState
			for _, st := range []string{"RCPT", "END-OF-MESSAGE"} {
				if a := h.Handle(context.Background(), sendReq(st), &cs); a != blockedAction {
					t.Fatalf("%s = %q, want send_blocked_action", st, a)
				}
				if v := testutil.ToFloat64(m.Requests.WithLabelValues("send", st, "blocked")); v != 1 {
					t.Errorf("%s requests_total{result=blocked} = %v", st, v)
				}
			}
			if len(fc.calls) != 0 {
				t.Errorf("redis was called for a blocked mailbox: %+v", fc.calls)
			}
			if n := lb.count("level=INFO msg=\"policyd: decision\""); n != 2 || lb.count("result=blocked") != 2 {
				t.Errorf("want two INFO decision lines with result=blocked:\n%s", lb.String())
			}
		})
	}
}

// Absent (not in the query), NULL or 0 blocks nobody: the limits apply as
// before.
func TestNotBlockedMailboxGoesToTheLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    limits.Value
	}{
		{"no column or NULL", limits.Value{}},
		{"zero", setv(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeCounter{}
			fc.res.Allowed = true
			h, m, _ := sqlHandler(t, "", fakeSource{row: limits.Row{Enabled: setv(1), SendMailbox: setv(100), SendBlocked: tc.v}}, fc)
			var cs connState
			if a := h.Handle(context.Background(), sendReq("RCPT"), &cs); a != "DUNNO" {
				t.Fatalf("RCPT = %q", a)
			}
			if len(fc.calls) != 1 || testutil.ToFloat64(m.Requests.WithLabelValues("send", "RCPT", "allowed")) != 1 {
				t.Errorf("calls = %+v, want one check and result allowed", fc.calls)
			}
		})
	}
}

// The block is on the send side only: receive and the status of receive
// do not see it; the status of send says blocked.
func TestBlockIsSendOnly(t *testing.T) {
	rows := map[string]limits.Row{"b@a.test": {Enabled: setv(1), SendBlocked: setv(1), ReceiveMailbox: setv(10)}}
	fc := &fakeCounter{}
	fc.res.Allowed = true
	h, _, _ := receiveHandler(t, "", rows, &aliasMap{rows: map[string][]string{"b@a.test": {"b@a.test"}}}, fc)
	var cs connState
	if a := h.Handle(context.Background(), rcptReq("b@a.test"), &cs); a != "DUNNO" {
		t.Fatalf("receive for a blocked mailbox = %q", a)
	}
	h.send = &fakeCounter{}
	st, err := h.Status(context.Background(), "b@a.test")
	if err != nil {
		t.Fatal(err)
	}
	if st.Send.State != "blocked" || st.Receive.State != "ok" {
		t.Errorf("status send %q receive %q, want blocked and ok", st.Send.State, st.Receive.State)
	}
}
