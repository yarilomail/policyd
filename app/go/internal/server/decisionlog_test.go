package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/yarilomail/policyd/internal/counter"
	"github.com/yarilomail/policyd/internal/limits"
	"github.com/yarilomail/policyd/internal/policy"
)

// decisionLines are the "policyd: decision" lines of a JSON log.
func decisionLines(t *testing.T, b *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	sc := bufio.NewScanner(bytes.NewReader(b.Bytes()))
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("not one JSON object per line: %q: %v", sc.Text(), err)
		}
		if m["msg"] == "policyd: decision" {
			out = append(out, m)
		}
	}
	return out
}

// jsonHandler is a Handler whose log is JSON at the level of log_level.
func jsonHandler(t *testing.T, extra string, rows map[string]limits.Row, fc *fakeCounter) (*Handler, *bytes.Buffer) {
	t.Helper()
	t.Setenv("POLICYD_TEST_DSN", "file::memory:")
	cfg := testConfig(t, "sql_driver: sqlite\nsql_dsn: ${POLICYD_TEST_DSN}\nlimits_sql_query: SELECT %s\n"+extra)
	b := &bytes.Buffer{}
	log := slog.New(slog.NewJSONHandler(b, &slog.HandlerOptions{Level: cfg.SlogLevel()}))
	return NewHandler(cfg, fc, fc, limits.NewResolver(mapSource(rows), cfg.SendLimit, cfg.ReceiveLimit, cfg.SQLCacheTTL.D()), nil, NewMetrics(), log), b
}

func fullSendReq(state string) policy.Request {
	r := sendReq(state)
	r["recipient"] = "<Bob@B.test>"
	r["client_address"] = "198.51.100.4"
	r["queue_id"] = "4ABC123"
	return r
}

// One line for each result, at the level of its rule, with the fields that
// the result knows.
func TestDecisionLineForEachResult(t *testing.T) {
	end := time.Date(2026, 12, 25, 18, 0, 0, 0, time.UTC)
	rows := map[string]limits.Row{
		"off@a.test":   {Enabled: setv(0)},
		"free@a.test":  {Enabled: setv(1), SendMailbox: setv(0), ReceiveMailbox: setv(0)},
		"alice@a.test": {Enabled: setv(1), SendMailbox: setv(10)},
	}
	common := map[string]any{"direction": "send", "sasl_username": "Alice@A.test", "client_address": "198.51.100.4",
		"queue_id": "4ABC123", "instance": "1.2.3"}
	for _, tc := range []struct {
		name, result, level string
		res                 counter.Result
		err                 error
		mod                 func(policy.Request)
		state               string
		want                map[string]any // besides common
		absent              []string
	}{
		{name: "allowed at the end of the message", result: "allowed", level: "DEBUG", state: "END-OF-MESSAGE",
			res:  counter.Result{Allowed: true, Used: 4, WindowEnd: end},
			want: map[string]any{"protocol_state": "END-OF-MESSAGE", "mailbox": "alice@a.test", "limit": 10.0, "level": "mailbox", "used": 4.0, "left": 6.0, "window_end": "2026-12-25T18:00:00Z"}},
		{name: "check at RCPT writes no counter", result: "allowed", level: "DEBUG", state: "RCPT",
			res:  counter.Result{Allowed: true, Used: 4, WindowEnd: end},
			want: map[string]any{"protocol_state": "RCPT", "recipient": "bob@b.test", "used": 4.0, "left": 6.0}},
		{name: "refused", result: "refused", level: "INFO", state: "END-OF-MESSAGE",
			res:  counter.Result{Allowed: false, Used: 9, WindowEnd: end},
			want: map[string]any{"mailbox": "alice@a.test", "limit": 10.0, "level": "mailbox", "used": 9.0, "left": 1.0, "window_end": "2026-12-25T18:00:00Z"}},
		{name: "exempt", result: "exempt", level: "DEBUG", state: "END-OF-MESSAGE",
			mod:    func(r policy.Request) { r["sasl_username"] = "off@a.test" },
			want:   map[string]any{"mailbox": "off@a.test", "sasl_username": "off@a.test"},
			absent: []string{"limit", "used"}},
		{name: "unlimited", result: "unlimited", level: "DEBUG", state: "END-OF-MESSAGE",
			mod:    func(r policy.Request) { r["sasl_username"] = "free@a.test" },
			want:   map[string]any{"mailbox": "free@a.test", "sasl_username": "free@a.test", "limit": 0.0, "level": "mailbox"},
			absent: []string{"used", "left"}},
		{name: "error: Redis failed", result: "error", level: "DEBUG", state: "END-OF-MESSAGE",
			err:    errors.New("redis down"),
			want:   map[string]any{"mailbox": "alice@a.test", "limit": 10.0},
			absent: []string{"used"}},
		{name: "unauthenticated", result: "unauthenticated", level: "DEBUG", state: "RCPT",
			mod:    func(r policy.Request) { delete(r, "sasl_username") },
			want:   map[string]any{"mailbox": "", "sasl_username": "", "recipient": "bob@b.test"},
			absent: []string{"limit"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeCounter{res: tc.res, err: tc.err}
			h, b := jsonHandler(t, "log_level: debug\n", rows, fc)
			r := fullSendReq(tc.state)
			r["sasl_username"] = "Alice@A.test"
			if tc.mod != nil {
				tc.mod(r)
			}
			var cs connState
			_ = h.Handle(context.Background(), r, &cs)
			lines := decisionLines(t, b)
			if len(lines) != 1 {
				t.Fatalf("decision lines = %d, want 1:\n%s", len(lines), b.String())
			}
			l := lines[0]
			if l["result"] != tc.result || l["level"] != tc.level && l["level"] != "mailbox" {
				t.Fatalf("result %v level %v, want %s %s", l["result"], l["level"], tc.result, tc.level)
			}
			for k, v := range common {
				if _, set := tc.want[k]; set {
					continue
				}
				if l[k] != v {
					t.Errorf("%s = %v, want %v", k, l[k], v)
				}
			}
			for k, v := range tc.want {
				if l[k] != v {
					t.Errorf("%s = %#v, want %#v", k, l[k], v)
				}
			}
			for _, k := range tc.absent {
				if _, ok := l[k]; ok {
					t.Errorf("%s is in the line: %v", k, l[k])
				}
			}
		})
	}
}

// The "level" key of a decision is the level of the limit, so the log level
// is checked on the raw line.
func TestDecisionLogLevel(t *testing.T) {
	rows := map[string]limits.Row{"alice@a.test": {Enabled: setv(1), SendMailbox: setv(10)}}
	for _, tc := range []struct {
		logLevel        string
		allowed, refuse bool // the line is written
	}{
		{"debug", true, true},
		{"info", false, true},
		{"warn", false, false},
		{"error", false, false},
	} {
		fc := &fakeCounter{res: counter.Result{Allowed: true, Used: 1}}
		h, b := jsonHandler(t, "log_level: "+tc.logLevel+"\n", rows, fc)
		var cs connState
		r := fullSendReq("END-OF-MESSAGE")
		r["sasl_username"] = "alice@a.test"
		_ = h.Handle(context.Background(), r, &cs)
		fc.res = counter.Result{Allowed: false, Used: 10}
		_ = h.Handle(context.Background(), r, &cs)
		out := b.String()
		if got := strings.Contains(out, `"level":"DEBUG","msg":"policyd: decision"`); got != tc.allowed {
			t.Errorf("log_level %s: Debug decision written %v, want %v:\n%s", tc.logLevel, got, tc.allowed, out)
		}
		if got := strings.Contains(out, `"level":"INFO","msg":"policyd: decision"`); got != tc.refuse {
			t.Errorf("log_level %s: INFO refusal written %v, want %v:\n%s", tc.logLevel, got, tc.refuse, out)
		}
	}
}

// The receive side: the recipient as counted and the mailbox of the alias.
func TestDecisionLineReceive(t *testing.T) {
	al := &aliasMap{rows: map[string][]string{"info@a.test": {"bob@a.test"}}}
	fc := &fakeCounter{res: counter.Result{Allowed: false, Used: 4}}
	h, _, lb := receiveHandler(t, "recipient_delimiter: \"+\"\n", map[string]limits.Row{"bob@a.test": {Enabled: setv(1), ReceiveMailbox: setv(4)}}, al, fc)
	var cs connState
	r := rcptReq("<Info+news@A.test>")
	r["queue_id"] = "5DEF"
	_ = h.Handle(context.Background(), r, &cs)
	for _, f := range []string{`level=INFO msg="policyd: decision" direction=receive protocol_state=RCPT result=refused mailbox=bob@a.test recipient=info@a.test`,
		"client_address=192.0.2.1", "queue_id=5DEF", "instance=9.8.7", "limit=4 level=mailbox used=4 left=0"} {
		if !strings.Contains(lb.String(), f) {
			t.Errorf("receive line lacks %s:\n%s", f, lb.String())
		}
	}
}
