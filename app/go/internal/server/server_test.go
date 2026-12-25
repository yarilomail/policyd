package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/yarilomail/policyd/internal/config"
	"github.com/yarilomail/policyd/internal/counter"
	"github.com/yarilomail/policyd/internal/limits"
	"github.com/yarilomail/policyd/internal/policy"
)

type call struct {
	op           string
	mailbox      string
	delta, limit int64
}

// fakeCounter records calls and answers with res or err.
type fakeCounter struct {
	mu    sync.Mutex
	calls []call
	res   counter.Result
	err   error
	block chan struct{}
}

func (f *fakeCounter) Check(_ context.Context, m string, limit int64) (counter.Result, error) {
	f.mu.Lock()
	f.calls = append(f.calls, call{"check", m, 0, limit})
	f.mu.Unlock()
	return f.res, f.err
}

func (f *fakeCounter) Add(_ context.Context, m string, d, limit int64) (counter.Result, error) {
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	f.calls = append(f.calls, call{"add", m, d, limit})
	f.mu.Unlock()
	return f.res, f.err
}

func testConfig(t *testing.T, extra string) config.Config {
	t.Helper()
	c, err := config.Parse([]byte("redis_addr: redis://127.0.0.1:6379/0\nadmin_listen: \"\"\n" + extra))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) { l.mu.Lock(); defer l.mu.Unlock(); return l.b.Write(p) }
func (l *logBuf) String() string              { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }
func (l *logBuf) count(s string) int          { return strings.Count(l.String(), s) }

func newHandler(t *testing.T, extra string, fc *fakeCounter) (*Handler, *Metrics, *logBuf) {
	lb := &logBuf{}
	m := NewMetrics()
	log := slog.New(slog.NewTextHandler(lb, &slog.HandlerOptions{Level: slog.LevelDebug}))
	cfg := testConfig(t, extra)
	return NewHandler(cfg, fc, fc, limits.NewResolver(nil, cfg.SendLimit, cfg.ReceiveLimit, 0), nil, m, log), m, lb
}

func sendReq(state string) policy.Request {
	return policy.Request{"request": "smtpd_access_policy", "policy_context": "send",
		"protocol_state": state, "sasl_username": "Alice@Example.COM", "recipient_count": "3", "instance": "1.2.3"}
}

func TestRcptChecksAndEndOfMessageAdds(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	h, m, _ := newHandler(t, "send_limit: 50\n", fc)
	var cs connState
	if a := h.Handle(context.Background(), sendReq("RCPT"), &cs); a != "DUNNO" {
		t.Fatalf("RCPT = %q", a)
	}
	if a := h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs); a != "DUNNO" {
		t.Fatalf("END-OF-MESSAGE = %q", a)
	}
	want := []call{{"check", "alice@example.com", 0, 50}, {"add", "alice@example.com", 3, 50}}
	if len(fc.calls) != 2 || fc.calls[0] != want[0] || fc.calls[1] != want[1] {
		t.Fatalf("calls = %+v, want %+v", fc.calls, want)
	}
	if v := testutil.ToFloat64(m.Requests.WithLabelValues("send", "END-OF-MESSAGE", "allowed")); v != 1 {
		t.Fatalf("allowed END-OF-MESSAGE requests = %v", v)
	}
}

func TestRefusalAndItsLog(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: false, Used: 50, FirstRefusal: true, WindowEnd: time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)}}
	h, m, lb := newHandler(t, "send_limit: 50\n", fc)
	var cs connState
	if a := h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs); a != "450 4.7.1 Sending limit reached, try again later" {
		t.Fatalf("refusal = %q", a)
	}
	fc.res.FirstRefusal = false
	_ = h.Handle(context.Background(), sendReq("RCPT"), &cs)
	if lb.count("level=INFO msg=\"policyd: sending limit reached\"") != 1 || lb.count("level=DEBUG msg=\"policyd: sending limit reached\"") != 1 {
		t.Fatalf("want one INFO then one Debug refusal line, log:\n%s", lb.String())
	}
	for _, f := range []string{"mailbox=alice@example.com", "limit=50", "used=50", "level=global", "free_at=2026-12-24T11:00:00Z"} {
		if !strings.Contains(lb.String(), f) {
			t.Errorf("refusal log lacks %s", f)
		}
	}
	if v := testutil.ToFloat64(m.Refusals.WithLabelValues("send", "global")); v != 2 {
		t.Fatalf("refusals = %v, want 2", v)
	}
}

func TestWrongStageOrContext(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  policy.Request
	}{
		{"DATA", sendReq("DATA")},
		{"MAIL", sendReq("MAIL")},
		{"receive context at the end of the message", func() policy.Request {
			r := sendReq("END-OF-MESSAGE")
			r["policy_context"] = "receive"
			return r
		}()},
		{"unknown context", func() policy.Request { r := sendReq("RCPT"); r["policy_context"] = "relay"; return r }()},
		{"no context", func() policy.Request { r := sendReq("RCPT"); delete(r, "policy_context"); return r }()},
		{"other request type", func() policy.Request { r := sendReq("RCPT"); r["request"] = "junk"; return r }()},
	} {
		for _, onErr := range []struct{ key, want string }{{"dunno", "DUNNO"}, {"defer", "451 4.3.0 Rate limit service unavailable"}} {
			fc := &fakeCounter{}
			h, m, lb := newHandler(t, "on_redis_error: "+onErr.key+"\n", fc)
			var cs connState
			for i := 0; i < 3; i++ {
				if a := h.Handle(context.Background(), tc.req, &cs); a != onErr.want {
					t.Fatalf("%s, on_redis_error %s: action %q, want %q", tc.name, onErr.key, a, onErr.want)
				}
			}
			if len(fc.calls) != 0 {
				t.Errorf("%s: the counter was called: %+v", tc.name, fc.calls)
			}
			if n := lb.count("level=ERROR"); n != 1 {
				t.Errorf("%s: %d ERROR lines on one connection, want 1", tc.name, n)
			}
			var total float64
			for _, label := range []string{"send", "receive", "unknown"} {
				for _, st := range []string{"DATA", "MAIL", "RCPT", "END-OF-MESSAGE"} {
					total += testutil.ToFloat64(m.Requests.WithLabelValues(label, st, "misconfigured"))
				}
			}
			if total != 3 {
				t.Errorf("%s: misconfigured requests = %v, want 3", tc.name, total)
			}
		}
	}
}

func TestRedisFailureGivesTheChosenAction(t *testing.T) {
	for _, tc := range []struct{ key, want string }{{"dunno", "DUNNO"}, {"defer", "451 4.3.0 Rate limit service unavailable"}} {
		fc := &fakeCounter{err: errors.New("redis down")}
		h, m, lb := newHandler(t, "on_redis_error: "+tc.key+"\n", fc)
		var cs connState
		for i := 0; i < 3; i++ {
			if a := h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs); a != tc.want {
				t.Fatalf("on_redis_error %s: %q, want %q", tc.key, a, tc.want)
			}
		}
		// The first request calls Redis and opens the gate; the next two
		// get the action without a call.
		if len(fc.calls) != 1 {
			t.Fatalf("on_redis_error %s: %d Redis calls, want 1", tc.key, len(fc.calls))
		}
		if n := lb.count("level=ERROR"); n != 1 {
			t.Fatalf("%d ERROR lines, want 1", n)
		}
		if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("redis")); v != 1 {
			t.Fatalf("backend errors = %v, want 1", v)
		}
		if v := testutil.ToFloat64(m.RedisSkipped); v != 2 {
			t.Fatalf("skipped = %v, want 2", v)
		}
		if v := testutil.ToFloat64(m.Requests.WithLabelValues("send", "END-OF-MESSAGE", "error")); v != 3 {
			t.Fatalf("error requests = %v, want 3", v)
		}
	}
}

func TestRequestsTheCounterDoesNotSee(t *testing.T) {
	for _, tc := range []struct {
		name, extra, result string
		mod                 func(policy.Request)
	}{
		{"no sasl_username", "", "unauthenticated", func(r policy.Request) { r["sasl_username"] = "" }},
		{"login too long", "", "error", func(r policy.Request) { r["sasl_username"] = strings.Repeat("a", 316) + "@b.cd" }},
		{"space in login", "", "error", func(r policy.Request) { r["sasl_username"] = "a b@c.d" }},
		{"control byte in login", "", "error", func(r policy.Request) { r["sasl_username"] = "a\x01b" }},
		{"no recipient_count at the end", "", "error", func(r policy.Request) { r["recipient_count"] = "" }},
		{"recipient_count 0", "", "error", func(r policy.Request) { r["recipient_count"] = "0" }},
		{"send_limit 0 is no limit", "send_limit: 0\n", "allowed", func(policy.Request) {}},
	} {
		fc := &fakeCounter{}
		h, m, _ := newHandler(t, tc.extra, fc)
		r := sendReq("END-OF-MESSAGE")
		tc.mod(r)
		var cs connState
		if a := h.Handle(context.Background(), r, &cs); a != "DUNNO" {
			t.Errorf("%s: %q, want DUNNO", tc.name, a)
		}
		if len(fc.calls) != 0 {
			t.Errorf("%s: the counter was called", tc.name)
		}
		if v := testutil.ToFloat64(m.Requests.WithLabelValues("send", "END-OF-MESSAGE", tc.result)); v != 1 {
			t.Errorf("%s: result %s = %v, want 1", tc.name, tc.result, v)
		}
	}
	if a, ok := normalizeLogin("<Bob@X.org>"); !ok || a != "bob@x.org" {
		t.Errorf("normalizeLogin(<Bob@X.org>) = %q, %v", a, ok)
	}
	if _, ok := normalizeLogin(strings.Repeat("a", 314) + "@b.cd"); !ok {
		t.Error("a login of 320 bytes was refused")
	}
	if _, ok := normalizeLogin(strings.Repeat("a", 321)); ok {
		t.Error("a login of 321 bytes was accepted")
	}
}

// A login without "@" is the identity of a sender as any other: it is counted
// by its lower-case form and stops at the global limit.
func TestLoginWithoutAtIsCountedUnderTheGlobalLimit(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	h, m, _ := newHandler(t, "send_limit: 2\n", fc)
	var cs connState
	r := sendReq("END-OF-MESSAGE")
	r["sasl_username"], r["recipient_count"] = "Alice", "2"
	if a := h.Handle(context.Background(), r, &cs); a != "DUNNO" {
		t.Fatalf("first message = %q", a)
	}
	fc.res = counter.Result{Allowed: false, Used: 2}
	r["recipient_count"] = "1"
	if a := h.Handle(context.Background(), r, &cs); a != "450 4.7.1 Sending limit reached, try again later" {
		t.Fatalf("message over the limit = %q", a)
	}
	want := []call{{"add", "alice", 2, 2}, {"add", "alice", 1, 2}}
	if len(fc.calls) != 2 || fc.calls[0] != want[0] || fc.calls[1] != want[1] {
		t.Fatalf("calls = %+v, want %+v", fc.calls, want)
	}
	if v := testutil.ToFloat64(m.Refusals.WithLabelValues("send", "global")); v != 1 {
		t.Fatalf("refusals = %v, want 1", v)
	}
}

// startServer serves on a free port and returns its address and a stop function.
func startServer(t *testing.T, extra string, fc Counter) (string, *Metrics, *logBuf, func() error) {
	t.Helper()
	cfg := testConfig(t, extra)
	lb := &logBuf{}
	log := slog.New(slog.NewTextHandler(lb, &slog.HandlerOptions{Level: slog.LevelDebug}))
	m := NewMetrics()
	srv := New(cfg, NewHandler(cfg, fc, fc, limits.NewResolver(nil, cfg.SendLimit, cfg.ReceiveLimit, 0), nil, m, log), m, log)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	var once sync.Once
	var serr error
	stop := func() error { once.Do(func() { cancel(); serr = <-done }); return serr }
	t.Cleanup(func() { _ = stop() })
	return ln.Addr().String(), m, lb, stop
}

func dial(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	return c, bufio.NewReader(c)
}

const wireRcpt = "request=smtpd_access_policy\npolicy_context=send\nprotocol_state=RCPT\nsasl_username=a@b.cd\n\n"

func TestSeveralRequestsOnOneConnection(t *testing.T) {
	addr, _, _, _ := startServer(t, "", &fakeCounter{res: counter.Result{Allowed: true}})
	c, r := dial(t, addr)
	for i := 0; i < 3; i++ {
		if _, err := io.WriteString(c, wireRcpt); err != nil {
			t.Fatal(err)
		}
		line, err := r.ReadString('\n')
		blank, _ := r.ReadString('\n')
		if err != nil || line != "action=DUNNO\n" || blank != "\n" {
			t.Fatalf("reply %d = %q %q, %v", i, line, blank, err)
		}
	}
}

func TestBadRequestClosesWithoutReply(t *testing.T) {
	for _, tc := range []struct{ name, in string }{
		{"larger than request_max_bytes", "a=" + strings.Repeat("x", 5000) + "\n\n"},
		{"more than request_max_attributes", func() string {
			var b strings.Builder
			for i := 0; i < 41; i++ {
				fmt.Fprintf(&b, "k%d=1\n", i)
			}
			return b.String() + "\n"
		}()},
		{"line without =", "garbage\n\n"},
	} {
		addr, _, lb, _ := startServer(t, "request_max_bytes: 4096\nrequest_max_attributes: 40\n", &fakeCounter{})
		c, r := dial(t, addr)
		_, _ = io.WriteString(c, tc.in)
		if b, err := r.ReadByte(); err == nil {
			t.Errorf("%s: got a reply byte %q, want the connection closed", tc.name, b)
		}
		deadline := time.Now().Add(2 * time.Second)
		for lb.count("level=WARN") == 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if lb.count("bad request") != 1 {
			t.Errorf("%s: want one WARN about a bad request, log:\n%s", tc.name, lb.String())
		}
	}
}

func TestConnMaxClosesTheNextConnection(t *testing.T) {
	addr, m, _, _ := startServer(t, "conn_max: 1\n", &fakeCounter{res: counter.Result{Allowed: true}})
	c1, r1 := dial(t, addr)
	_, _ = io.WriteString(c1, wireRcpt)
	if l, _ := r1.ReadString('\n'); l != "action=DUNNO\n" {
		t.Fatalf("first connection: %q", l)
	}
	_, r2 := dial(t, addr)
	if _, err := r2.ReadByte(); err == nil {
		t.Fatal("second connection over conn_max was served")
	}
	if v := testutil.ToFloat64(m.ConnRefused); v != 1 {
		t.Fatalf("conn refused = %v", v)
	}
	if v := testutil.ToFloat64(m.ConnOpen); v != 1 {
		t.Fatalf("conn open = %v, want 1", v)
	}
}

func TestIdleConnectionIsClosed(t *testing.T) {
	addr, _, _, _ := startServer(t, "conn_idle_timeout: 200ms\n", &fakeCounter{})
	_, r := dial(t, addr)
	start := time.Now()
	if _, err := r.ReadByte(); err == nil {
		t.Fatal("idle connection got data")
	}
	if d := time.Since(start); d < 150*time.Millisecond || d > 3*time.Second {
		t.Fatalf("idle connection closed after %v, want about 200ms", d)
	}
}

func TestShutdownWaitsForARequestThenCloses(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: true}, block: make(chan struct{})}
	addr, _, _, stop := startServer(t, "shutdown_drain: 2s\n", fc)
	c, r := dial(t, addr)
	_, _ = io.WriteString(c, "request=smtpd_access_policy\npolicy_context=send\nprotocol_state=END-OF-MESSAGE\nsasl_username=a@b.cd\nrecipient_count=1\n\n")
	time.Sleep(100 * time.Millisecond)
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	time.Sleep(100 * time.Millisecond)
	close(fc.block)
	if l, _ := r.ReadString('\n'); l != "action=DUNNO\n" {
		t.Fatalf("the request in flight at shutdown got %q", l)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after the drain")
	}
}

// A request that waits on Redis when SIGTERM comes is answered from the
// counter: the shutdown does not cancel its Redis commands. Redis holds the
// writes with CLIENT PAUSE; the message goes over the limit, so policyd sends
// a second command (the DECRBY) after the shutdown began.
func TestShutdownDoesNotCancelARequestOnRedis(t *testing.T) {
	url := os.Getenv("POLICYD_TEST_REDIS")
	if url == "" {
		if os.Getenv("POLICYD_REQUIRE_REDIS") == "1" {
			t.Fatal("POLICYD_TEST_REDIS is not set and POLICYD_REQUIRE_REDIS=1")
		}
		t.Skip("POLICYD_TEST_REDIS is not set")
	}
	rdb, err := counter.NewClient(counter.ClientOptions{Addr: url, OpTimeout: 5 * time.Second, PoolSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()
	prefix := fmt.Sprintf("test:%s:%d:", t.Name(), time.Now().UnixNano())
	c := counter.New(rdb, prefix, "send", time.Hour, 5*time.Second)
	addr, m, _, stop := startServer(t, "send_limit: 1\nshutdown_drain: 5s\nredis_op_timeout: 5s\n", c)
	conn, r := dial(t, addr)
	eom := "request=smtpd_access_policy\npolicy_context=send\nprotocol_state=END-OF-MESSAGE\nsasl_username=a@b.cd\nrecipient_count=1\n\n"
	_, _ = io.WriteString(conn, eom)
	if l, _ := r.ReadString('\n'); l != "action=DUNNO\n" {
		t.Fatalf("first message = %q", l)
	}
	_, _ = r.ReadString('\n')
	if err := rdb.Do(context.Background(), "CLIENT", "PAUSE", "500", "WRITE").Err(); err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(conn, eom)
	time.Sleep(100 * time.Millisecond)
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	if l, _ := r.ReadString('\n'); l != "action=450 4.7.1 Sending limit reached, try again later\n" {
		t.Fatalf("the message in flight at shutdown got %q", l)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("redis")); v != 0 {
		t.Fatalf("backend errors = %v, want 0", v)
	}
	keys, _ := rdb.Keys(context.Background(), prefix+"send:*").Result()
	if len(keys) != 1 {
		t.Fatalf("keys = %v", keys)
	}
	if n, _ := rdb.Get(context.Background(), keys[0]).Int(); n != 1 {
		t.Fatalf("counter = %d, want 1: the refused message must be taken back", n)
	}
}

func TestShutdownClosesAfterTheDrain(t *testing.T) {
	addr, _, _, stop := startServer(t, "shutdown_drain: 200ms\nconn_idle_timeout: 1h\n", &fakeCounter{})
	_, _ = dial(t, addr)
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 150*time.Millisecond || d > 3*time.Second {
		t.Fatalf("Serve returned after %v, want about shutdown_drain (200ms)", d)
	}
}

func TestStateLabel(t *testing.T) {
	if stateLabel("RCPT") != "RCPT" || stateLabel("anything") != "unknown" {
		t.Fatal("stateLabel")
	}
}

// fakeSource answers the limits query with row or err.
type fakeSource struct {
	row limits.Row
	err error
}

func (f fakeSource) Lookup(context.Context, string) (limits.Row, error) { return f.row, f.err }

func sqlHandler(t *testing.T, extra string, src limits.Source, fc *fakeCounter) (*Handler, *Metrics, *logBuf) {
	t.Helper()
	t.Setenv("POLICYD_TEST_DSN", "file::memory:")
	cfg := testConfig(t, "sql_driver: sqlite\nsql_dsn: ${POLICYD_TEST_DSN}\nlimits_sql_query: SELECT %s\n"+extra)
	lb := &logBuf{}
	m := NewMetrics()
	log := slog.New(slog.NewTextHandler(lb, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return NewHandler(cfg, fc, fc, limits.NewResolver(src, cfg.SendLimit, cfg.ReceiveLimit, cfg.SQLCacheTTL.D()), nil, m, log), m, lb
}

func setv(n int64) limits.Value { return limits.Value{N: n, Set: true} }

func TestDatabaseLimitAndItsLevel(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: false, Used: 20}}
	h, m, lb := sqlHandler(t, "", fakeSource{row: limits.Row{Enabled: setv(1), SendDomain: setv(20)}}, fc)
	var cs connState
	if a := h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs); a != "450 4.7.1 Sending limit reached, try again later" {
		t.Fatalf("over the domain limit = %q", a)
	}
	if len(fc.calls) != 1 || fc.calls[0] != (call{"add", "alice@example.com", 3, 20}) {
		t.Fatalf("calls = %+v, want an add with the domain limit 20", fc.calls)
	}
	if v := testutil.ToFloat64(m.Refusals.WithLabelValues("send", "domain")); v != 1 {
		t.Fatalf("refusals at level domain = %v", v)
	}
	if !strings.Contains(lb.String(), "level=domain") || !strings.Contains(lb.String(), "limit=20") {
		t.Fatalf("refusal log lacks level=domain limit=20:\n%s", lb.String())
	}
	if v := testutil.ToFloat64(m.SQLCache.WithLabelValues("miss")); v != 1 {
		t.Fatalf("sql cache misses = %v", v)
	}
	_ = h.Handle(context.Background(), sendReq("RCPT"), &cs)
	if v := testutil.ToFloat64(m.SQLCache.WithLabelValues("hit")); v != 1 {
		t.Fatalf("sql cache hits = %v, want 1 within sql_cache_ttl", v)
	}
}

func TestMailboxOutsideTheLimitsIsNotCounted(t *testing.T) {
	fc := &fakeCounter{}
	h, m, _ := sqlHandler(t, "", fakeSource{row: limits.Row{Enabled: setv(0), SendMailbox: setv(1)}}, fc)
	var cs connState
	for _, st := range []string{"RCPT", "END-OF-MESSAGE"} {
		if a := h.Handle(context.Background(), sendReq(st), &cs); a != "DUNNO" {
			t.Fatalf("%s = %q", st, a)
		}
		if v := testutil.ToFloat64(m.Requests.WithLabelValues("send", st, "exempt")); v != 1 {
			t.Fatalf("%s exempt = %v", st, v)
		}
	}
	if len(fc.calls) != 0 {
		t.Fatalf("the counter was called: %+v", fc.calls)
	}
}

// A failed query gives the global limit, one sql backend error for each
// query and one ERROR line in error_log_interval.
func TestDatabaseFailureGivesTheGlobalLimit(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	h, m, lb := sqlHandler(t, "send_limit: 7\nsql_cache_ttl: 0s\n", fakeSource{err: errors.New("connection refused")}, fc)
	var cs connState
	for i := 0; i < 2; i++ {
		if a := h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs); a != "DUNNO" {
			t.Fatalf("request %d = %q", i, a)
		}
	}
	if fc.calls[0].limit != 7 || fc.calls[1].limit != 7 {
		t.Fatalf("calls = %+v, want the global limit 7", fc.calls)
	}
	if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("sql")); v != 2 {
		t.Fatalf("sql backend errors = %v, want 2", v)
	}
	if n := lb.count("level=ERROR msg=\"policyd: limits_sql_query failed"); n != 1 {
		t.Fatalf("%d ERROR lines, want 1:\n%s", n, lb.String())
	}
}

// All sql_max_conns connections are busy: the request waits for one at most
// sql_timeout, then the global limit applies and the sql error is counted.
func TestBusyDatabasePoolGivesTheGlobalLimitWithinTheTimeout(t *testing.T) {
	path := t.TempDir() + "/users.db"
	db, err := limits.Open("sqlite", "file:"+path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("CREATE TABLE policyd_limits (name TEXT PRIMARY KEY, send_limit INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO policyd_limits VALUES ('alice@example.com', 50)"); err != nil {
		t.Fatal(err)
	}
	q, err := limits.ParseQuery("sqlite", "SELECT NULL AS policyd_enabled, (SELECT send_limit FROM policyd_limits WHERE name = %s) AS policyd_send_mailbox,"+
		" NULL AS policyd_receive_mailbox, NULL AS policyd_send_domain, NULL AS policyd_receive_domain")
	if err != nil {
		t.Fatal(err)
	}
	held, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	h, m, _ := sqlHandler(t, "send_limit: 300\nsql_timeout: 300ms\nsql_max_conns: 1\nsql_cache_ttl: 0s\n",
		limits.NewSQL(db, q, 300*time.Millisecond), fc)
	var cs connState
	start := time.Now()
	_ = h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs)
	took := time.Since(start)
	if took < 250*time.Millisecond || took > 2*time.Second {
		t.Fatalf("the request took %v, want about sql_timeout (300ms)", took)
	}
	if len(fc.calls) != 1 || fc.calls[0].limit != 300 {
		t.Fatalf("calls = %+v, want the global limit 300", fc.calls)
	}
	if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("sql")); v != 1 {
		t.Fatalf("sql backend errors = %v, want 1", v)
	}
	_ = held.Close()
	_ = h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs)
	if fc.calls[1].limit != 50 {
		t.Fatalf("with a free connection the limit is %d, want the mailbox limit 50", fc.calls[1].limit)
	}
}

// flakySource answers row until fail is set.
type flakySource struct {
	mu   sync.Mutex
	row  limits.Row
	fail bool
}

func (f *flakySource) Lookup(context.Context, string) (limits.Row, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail {
		return limits.Row{}, errors.New("connection refused")
	}
	return f.row, nil
}

// A failed refresh keeps the mailbox limit; the failure is counted and
// logged.
func TestFailedRefreshKeepsTheMailboxLimitAndCountsTheError(t *testing.T) {
	src := &flakySource{row: limits.Row{Enabled: setv(1), SendMailbox: setv(10)}}
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	h, m, lb := sqlHandler(t, "sql_cache_ttl: 1ms\n", src, fc)
	var cs connState
	_ = h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs)
	time.Sleep(5 * time.Millisecond)
	src.mu.Lock()
	src.fail = true
	src.mu.Unlock()
	_ = h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs)
	if len(fc.calls) != 2 || fc.calls[1].limit != 10 {
		t.Fatalf("calls = %+v, want the mailbox limit 10 after the failed refresh", fc.calls)
	}
	if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("sql")); v != 1 {
		t.Fatalf("sql backend errors = %v, want 1", v)
	}
	if lb.count("level=ERROR msg=\"policyd: limits_sql_query failed") != 1 {
		t.Fatalf("want one ERROR line:\n%s", lb.String())
	}
}

// aliasMap answers like the relay query: the row of the address, else the
// @domain row.
type aliasMap struct {
	mu         sync.Mutex
	rows       map[string][]string
	err        error
	failDomain bool // only the query of an @domain row fails
}

func (a *aliasMap) Targets(_ context.Context, addr string) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return nil, a.err
	}
	if a.failDomain && strings.HasPrefix(addr, "@") {
		return nil, errors.New("connection refused")
	}
	if v, ok := a.rows[addr]; ok {
		return v, nil
	}
	if i := strings.LastIndexByte(addr, '@'); i > 0 {
		return a.rows[addr[i:]], nil
	}
	return nil, nil
}

func rcptReq(rcpt string) policy.Request {
	return policy.Request{"request": "smtpd_access_policy", "policy_context": "receive", "protocol_state": "RCPT",
		"recipient": rcpt, "client_address": "192.0.2.1", "instance": "9.8.7"}
}

// receiveHandler has a database with the given limits rows and alias rows.
func receiveHandler(t *testing.T, extra string, rows map[string]limits.Row, al *aliasMap, fc *fakeCounter) (*Handler, *Metrics, *logBuf) {
	t.Helper()
	t.Setenv("POLICYD_TEST_DSN", "file::memory:")
	cfg := testConfig(t, "sql_driver: sqlite\nsql_dsn: ${POLICYD_TEST_DSN}\nlimits_sql_query: SELECT %s\nalias_sql_query: SELECT %s\n"+extra)
	lb := &logBuf{}
	m := NewMetrics()
	log := slog.New(slog.NewTextHandler(lb, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var h *Handler
	aliases := limits.NewAliases(al, cfg.AliasMaxHops, cfg.SQLCacheTTL.D(), func(err error) { h.SQLError("alias_sql_query", err) })
	h = NewHandler(cfg, &fakeCounter{}, fc, limits.NewResolver(mapSource(rows), cfg.SendLimit, cfg.ReceiveLimit, cfg.SQLCacheTTL.D()), aliases, m, log)
	return h, m, lb
}

type mapSource map[string]limits.Row

func (s mapSource) Lookup(_ context.Context, addr string) (limits.Row, error) { return s[addr], nil }

func TestReceiveCountsOnTheMailboxOfTheAlias(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: false, Used: 4}}
	al := &aliasMap{rows: map[string][]string{"@c.test": {"catchall@c.test"}, "catchall@c.test": {"catchall@c.test"},
		"info@a.test": {"bob@a.test"}, "bob@a.test": {"bob@a.test"}}}
	h, m, lb := receiveHandler(t, "recipient_delimiter: \"+\"\n", map[string]limits.Row{
		"bob@a.test": {Enabled: setv(1), ReceiveMailbox: setv(4)},
	}, al, fc)
	var cs connState
	if a := h.Handle(context.Background(), rcptReq("<Info+news@A.test>"), &cs); a != "450 4.7.1 Receiving limit reached, try again later" {
		t.Fatalf("over the limit of the mailbox = %q", a)
	}
	if a := h.Handle(context.Background(), rcptReq("someone@c.test"), &cs); a == "DUNNO" {
		t.Fatalf("catch-all = %q", a)
	}
	want := []call{{"add", "bob@a.test", 1, 4}, {"add", "catchall@c.test", 1, 1000}}
	if len(fc.calls) != 2 || fc.calls[0] != want[0] || fc.calls[1] != want[1] {
		t.Fatalf("calls = %+v, want %+v", fc.calls, want)
	}
	if v := testutil.ToFloat64(m.Refusals.WithLabelValues("receive", "mailbox")); v != 1 {
		t.Fatalf("receive refusals at the mailbox level = %v", v)
	}
	if !strings.Contains(lb.String(), "mailbox=bob@a.test recipient=info@a.test") {
		t.Fatalf("refusal log lacks the mailbox and the recipient:\n%s", lb.String())
	}
	if v := testutil.ToFloat64(m.Requests.WithLabelValues("receive", "RCPT", "refused")); v != 2 {
		t.Fatalf("refused receive requests = %v", v)
	}
}

func TestReceiveSeveralMailboxesAndOutsideTheLimits(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	al := &aliasMap{rows: map[string][]string{"team@a.test": {"x@a.test", "y@a.test"}, "x@a.test": {"x@a.test"}, "y@a.test": {"y@a.test"},
		"off@a.test": {"off@a.test"}}}
	h, m, _ := receiveHandler(t, "receive_limit: 77\n", map[string]limits.Row{
		"x@a.test": {Enabled: setv(1), ReceiveMailbox: setv(1)}, "off@a.test": {Enabled: setv(0)},
	}, al, fc)
	var cs connState
	_ = h.Handle(context.Background(), rcptReq("team@a.test"), &cs)
	if len(fc.calls) != 1 || fc.calls[0] != (call{"add", "team@a.test", 1, 77}) {
		t.Fatalf("calls = %+v, want the alias address with the global limit", fc.calls)
	}
	if a := h.Handle(context.Background(), rcptReq("off@a.test"), &cs); a != "DUNNO" || len(fc.calls) != 1 {
		t.Fatalf("limits_enabled 0 = %q, calls %+v", a, fc.calls)
	}
	if v := testutil.ToFloat64(m.Requests.WithLabelValues("receive", "RCPT", "exempt")); v != 1 {
		t.Fatalf("exempt = %v", v)
	}
}

// A loop in the alias table gives the global limit on the alias row, with a
// warning. A failed alias query without an earlier answer: the recipient is
// not counted (DUNNO), the query is a sql backend error, logged once in
// error_log_interval.
func TestReceiveAliasLoopAndFailure(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	al := &aliasMap{rows: map[string][]string{"l1@a.test": {"l2@a.test"}, "l2@a.test": {"l1@a.test"}}}
	h, m, lb := receiveHandler(t, "receive_limit: 50\nsql_cache_ttl: 0s\n", nil, al, fc)
	var cs connState
	_ = h.Handle(context.Background(), rcptReq("l1@a.test"), &cs)
	if len(fc.calls) != 1 || fc.calls[0] != (call{"add", "l1@a.test", 1, 50}) || lb.count("level=WARN msg=\"policyd: the alias table does not resolve") != 1 {
		t.Fatalf("loop: calls %+v, log:\n%s", fc.calls, lb.String())
	}
	al.mu.Lock()
	al.err = errors.New("connection refused")
	al.mu.Unlock()
	for _, r := range []string{"u@a.test", "v@a.test"} {
		if a := h.Handle(context.Background(), rcptReq(r), &cs); a != "DUNNO" {
			t.Fatalf("%s during the failure = %q", r, a)
		}
	}
	if len(fc.calls) != 1 {
		t.Fatalf("failure: calls %+v, want no count", fc.calls)
	}
	if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("sql")); v != 2 {
		t.Fatalf("sql backend errors = %v, want one for each failed query", v)
	}
	if v := testutil.ToFloat64(m.Requests.WithLabelValues("receive", "RCPT", "error")); v != 2 {
		t.Fatalf("receive errors = %v", v)
	}
	if n := lb.count("level=ERROR msg=\"policyd: alias_sql_query failed"); n != 1 {
		t.Fatalf("%d ERROR lines, want 1:\n%s", n, lb.String())
	}
}

// A sender can invent any address in a catch-all domain. 10 000 of them
// leave a bounded number of counter keys in a real Redis: with the alias
// query failing (none), with a catch-all to several mailboxes (one, the
// @domain row) and with a loop behind the catch-all (one).
func TestInventedAddressesLeaveBoundedRedisKeys(t *testing.T) {
	url := os.Getenv("POLICYD_TEST_REDIS")
	if url == "" {
		if os.Getenv("POLICYD_REQUIRE_REDIS") == "1" {
			t.Fatal("POLICYD_TEST_REDIS is not set and POLICYD_REQUIRE_REDIS=1")
		}
		t.Skip("POLICYD_TEST_REDIS is not set")
	}
	rdb, err := counter.NewClient(counter.ClientOptions{Addr: url, OpTimeout: 5 * time.Second, PoolSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()
	for _, tc := range []struct {
		name  string
		rows  map[string][]string
		fail  bool
		keys  int
		which string
	}{
		{"query failing", map[string][]string{"@c.test": {"catchall@c.test"}}, true, 0, ""},
		{"@domain row failing", map[string][]string{"@c.test": {"catchall@c.test"}, "catchall@c.test": {"catchall@c.test"}}, false, 0, ""},
		{"catch-all to several", map[string][]string{"@c.test": {"x@a.test", "y@a.test"}, "x@a.test": {"x@a.test"}, "y@a.test": {"y@a.test"}}, false, 1, "@c.test"},
		{"loop behind the catch-all", map[string][]string{"@c.test": {"l1@a.test"}, "l1@a.test": {"l2@a.test"}, "l2@a.test": {"l1@a.test"}}, false, 1, "@c.test"},
	} {
		prefix := fmt.Sprintf("test:%s:%d:", strings.ReplaceAll(tc.name, " ", "-"), time.Now().UnixNano())
		al := &aliasMap{rows: tc.rows, failDomain: tc.name == "@domain row failing"}
		if tc.fail {
			al.err = errors.New("connection refused")
		}
		h, _, _ := receiveHandler(t, "receive_limit: 100000\n", nil, al, nil)
		h.receive = counter.New(rdb, prefix, "receive", time.Hour, 5*time.Second)
		// The cache must stay empty too.
		h.aliases = limits.NewAliases(al, 5, time.Minute, func(error) {})
		var cs connState
		for i := 0; i < 10000; i++ {
			_ = h.Handle(context.Background(), rcptReq(fmt.Sprintf("x%d@c.test", i)), &cs)
		}
		keys, err := rdb.Keys(context.Background(), prefix+"*").Result()
		if err != nil {
			t.Fatal(err)
		}
		if len(keys) != tc.keys {
			t.Errorf("%s: %d keys under the prefix, want %d", tc.name, len(keys), tc.keys)
		} else if tc.which != "" && !strings.HasSuffix(keys[0], ":"+tc.which) {
			t.Errorf("%s: key %s, want the %s row", tc.name, keys[0], tc.which)
		}
		if len(keys) > 0 {
			_ = rdb.Del(context.Background(), keys...).Err()
		}
		// No invented address takes an entry in the alias cache. With the
		// @domain row failing the one entry is that failure, which holds the
		// next try of the row to one in sql_cache_ttl.
		if tc.name == "@domain row failing" {
			if n := h.aliases.CacheSize(); n != 1 || !h.aliases.CacheHas("@c.test") {
				t.Errorf("%s: the alias cache holds %d entries (@c.test %v), want only the failed @c.test", tc.name, n, h.aliases.CacheHas("@c.test"))
			}
		}
	}
}

func TestReceiveRecipientChecks(t *testing.T) {
	fc := &fakeCounter{}
	h, m, _ := receiveHandler(t, "", nil, &aliasMap{}, fc)
	var cs connState
	for _, r := range []string{"", "nobody", "a b@c.d"} {
		if a := h.Handle(context.Background(), rcptReq(r), &cs); a != "DUNNO" {
			t.Errorf("recipient %q = %q", r, a)
		}
	}
	if len(fc.calls) != 0 {
		t.Fatalf("the counter was called: %+v", fc.calls)
	}
	if v := testutil.ToFloat64(m.Requests.WithLabelValues("receive", "RCPT", "error")); v != 3 {
		t.Fatalf("receive errors = %v", v)
	}
	for in, want := range map[string]string{"a+b@d": "a@d", "a@d": "a@d", "+a@d": "+a@d", "a+b+c@d": "a@d"} {
		if got := stripDelimiter(in, "+"); got != want {
			t.Errorf("stripDelimiter(%q) = %q, want %q", in, got, want)
		}
	}
	if got := stripDelimiter("a+b@d", ""); got != "a+b@d" {
		t.Errorf("no delimiter: %q", got)
	}
}

func TestReceiveRedisFailure(t *testing.T) {
	fc := &fakeCounter{err: errors.New("redis down")}
	h, m, _ := receiveHandler(t, "on_redis_error: defer\n", nil, &aliasMap{}, fc)
	var cs connState
	if a := h.Handle(context.Background(), rcptReq("a@b.test"), &cs); a != "451 4.3.0 Rate limit service unavailable" {
		t.Fatalf("redis failure = %q", a)
	}
	if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("redis")); v != 1 {
		t.Fatalf("redis errors = %v", v)
	}
}

func TestReceiveNoLimitAndFirstRefusal(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: false, Used: 3, FirstRefusal: true}}
	h, _, lb := receiveHandler(t, "", map[string]limits.Row{"z@a.test": {Enabled: setv(1), ReceiveMailbox: setv(0)}}, &aliasMap{}, fc)
	var cs connState
	if a := h.Handle(context.Background(), rcptReq("z@a.test"), &cs); a != "DUNNO" || len(fc.calls) != 0 {
		t.Fatalf("receive limit 0 = %q, calls %+v", a, fc.calls)
	}
	_ = h.Handle(context.Background(), rcptReq("w@a.test"), &cs)
	if lb.count("level=INFO msg=\"policyd: receiving limit reached\"") != 1 {
		t.Fatalf("want one INFO refusal line:\n%s", lb.String())
	}
}

func TestRequestTimeout(t *testing.T) {
	t.Setenv("POLICYD_TEST_DSN", "x")
	for _, tc := range []struct {
		extra string
		want  time.Duration
	}{
		{"redis_op_timeout: 1s\n", time.Second},
		{"redis_op_timeout: 1s\nsql_driver: sqlite\nsql_dsn: ${POLICYD_TEST_DSN}\nlimits_sql_query: SELECT %s\nsql_timeout: 2s\n", 3 * time.Second},
		{"redis_op_timeout: 1s\nsql_driver: sqlite\nsql_dsn: ${POLICYD_TEST_DSN}\nlimits_sql_query: SELECT %s\nsql_timeout: 2s\nalias_sql_query: SELECT %s\nalias_max_hops: 3\n", 13 * time.Second},
	} {
		if got := New(testConfig(t, tc.extra), nil, nil, nil).requestTimeout(); got != tc.want {
			t.Errorf("%q: %v, want %v", tc.extra, got, tc.want)
		}
	}
}

func (f *fakeCounter) Peek(_ context.Context, key string) (counter.Usage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{"peek", key, 0, 0})
	return counter.Usage{Key: "k:" + key, Used: f.res.Used, WindowEnd: f.res.WindowEnd}, f.err
}

func (f *fakeCounter) Reset(_ context.Context, key string) (counter.Usage, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{"reset", key, 0, 0})
	return counter.Usage{Key: "k:" + key}, true, f.err
}

// status of a user who is a login and a recipient: the send side counts on
// the login, the receive side on the mailbox its alias resolves to; the
// three levels, the one that applied, used, left, state and the end of the
// window, taken from the counter.
func TestStatusShowsTheKeyAfterTheAlias(t *testing.T) {
	recvEnd := time.Date(2026, 12, 24, 10, 47, 13, 0, time.UTC)
	recv := &fakeCounter{res: counter.Result{Used: 7, WindowEnd: recvEnd}}
	al := &aliasMap{rows: map[string][]string{"info@a.test": {"bob@a.test"}, "bob@a.test": {"bob@a.test"}}}
	h, _, _ := receiveHandler(t, "send_limit: 300\nreceive_limit: 1000\n", map[string]limits.Row{
		"info@a.test": {Enabled: setv(1), SendDomain: setv(100)},
		"bob@a.test":  {Enabled: setv(1), ReceiveMailbox: setv(7), ReceiveDomain: setv(50)},
	}, al, recv)
	send := &fakeCounter{res: counter.Result{Used: 40}}
	h.send = send
	st, err := h.Status(context.Background(), "Info@A.test")
	if err != nil {
		t.Fatal(err)
	}
	if st.User != "info@a.test" {
		t.Fatalf("status = %+v", st)
	}
	s := st.Send
	if s.Key != "info@a.test" || s.Mailbox != nil || s.Domain == nil || *s.Domain != 100 || s.Global != 300 || s.Applies != "domain" ||
		s.Limit != 100 || s.Used != 40 || s.Left == nil || *s.Left != 60 || s.State != "ok" || s.FreeAt != nil || s.WindowEnd != nil {
		t.Errorf("send = %+v; want no window end and no free_at without a counter", s)
	}
	r := st.Receive
	if r.Key != "bob@a.test" || r.Mailbox == nil || *r.Mailbox != 7 || r.Domain == nil || *r.Domain != 50 || r.Global != 1000 ||
		r.Applies != "mailbox" || r.Limit != 7 || r.Used != 7 || *r.Left != 0 || r.State != "limited" ||
		r.WindowEnd == nil || !r.WindowEnd.Equal(recvEnd) || r.FreeAt == nil || !r.FreeAt.Equal(recvEnd) {
		t.Errorf("receive = %+v; want window_end and free_at %v from the counter", r, recvEnd)
	}
	// Each direction has its own window: no window of one fills the other.
	if b, _ := json.Marshal(st); bytes.Contains(b, []byte(`"hour`)) {
		t.Errorf("status JSON still has an hour field: %s", b)
	}
	if len(recv.calls) != 1 || recv.calls[0] != (call{"peek", "bob@a.test", 0, 0}) {
		t.Errorf("receive counter calls = %+v, want one peek of bob@a.test", recv.calls)
	}
	if _, err := h.Status(context.Background(), "a b"); !IsBadRequest(err) {
		t.Errorf("bad user: %v", err)
	}
}

func TestStatusStates(t *testing.T) {
	al := &aliasMap{rows: map[string][]string{"team@a.test": {"x@a.test", "y@a.test"}, "x@a.test": {"x@a.test"}, "y@a.test": {"y@a.test"}}}
	h, _, _ := receiveHandler(t, "", map[string]limits.Row{
		"off@a.test":  {Enabled: setv(0)},
		"free@a.test": {Enabled: setv(1), SendMailbox: setv(0)},
	}, al, &fakeCounter{})
	h.send = &fakeCounter{}
	if st, _ := h.Status(context.Background(), "off@a.test"); st.Send.State != "exempt" || st.Receive.State != "exempt" {
		t.Errorf("limits_enabled 0 = %+v", st)
	}
	if st, _ := h.Status(context.Background(), "free@a.test"); st.Send.State != "unlimited" || st.Send.Left != nil {
		t.Errorf("limit 0 = %+v", st.Send)
	}
	if st, _ := h.Status(context.Background(), "team@a.test"); st.Receive.Key != "team@a.test" || st.Receive.Applies != "global" {
		t.Errorf("several mailboxes = %+v", st.Receive)
	}
	al.mu.Lock()
	al.err = errors.New("down")
	al.mu.Unlock()
	if st, _ := h.Status(context.Background(), "new@a.test"); st.Receive.State != "unknown" || st.Receive.Error == "" {
		t.Errorf("unknown alias = %+v", st.Receive)
	}
}

// reset deletes only the key of the current window of the direction asked,
// on a real Redis, with the flag of its first refusal: the other
// direction and other mailboxes stay.
func TestResetDeletesOnlyTheCurrentWindowOfTheDirection(t *testing.T) {
	url := os.Getenv("POLICYD_TEST_REDIS")
	if url == "" {
		if os.Getenv("POLICYD_REQUIRE_REDIS") == "1" {
			t.Fatal("POLICYD_TEST_REDIS is not set and POLICYD_REQUIRE_REDIS=1")
		}
		t.Skip("POLICYD_TEST_REDIS is not set")
	}
	rdb, err := counter.NewClient(counter.ClientOptions{Addr: url, OpTimeout: 5 * time.Second, PoolSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()
	ctx := context.Background()
	prefix := fmt.Sprintf("test:reset:%d:", time.Now().UnixNano())
	now := time.Date(2026, 12, 24, 10, 30, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	al := &aliasMap{rows: map[string][]string{"info@a.test": {"bob@a.test"}, "bob@a.test": {"bob@a.test"}}}
	h, _, _ := receiveHandler(t, "", nil, al, nil)
	h.send = counter.New(rdb, prefix, "send", time.Hour, 5*time.Second).WithClock(clock)
	h.receive = counter.New(rdb, prefix, "receive", time.Hour, 5*time.Second).WithClock(clock)
	keys := map[string]string{
		"send now":      prefix + "send:info@a.test",
		"receive now":   prefix + "receive:bob@a.test",
		"receive raw":   prefix + "receive:info@a.test",
		"logged":        prefix + "logged:send:info@a.test",
		"other mailbox": prefix + "send:carol@a.test",
	}
	for _, k := range keys {
		if err := rdb.Set(ctx, k, 5, time.Hour).Err(); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, k := range keys {
			_ = rdb.Del(ctx, k).Err()
		}
	}()
	exists := func(name string) bool { n, _ := rdb.Exists(ctx, keys[name]).Result(); return n == 1 }

	res, err := h.Reset(ctx, "Info@A.test", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Deleted) != 1 || res.Deleted[0] != (ResetKey{Direction: "send", Key: keys["send now"], Existed: true}) {
		t.Fatalf("reset send = %+v", res)
	}
	for name, want := range map[string]bool{"send now": false, "receive now": true, "receive raw": true,
		"logged": false, "other mailbox": true} {
		if exists(name) != want {
			t.Errorf("after reset send: %s exists %v, want %v", name, !want, want)
		}
	}
	res, err = h.Reset(ctx, "info@a.test", false, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Deleted) != 1 || res.Deleted[0] != (ResetKey{Direction: "receive", Key: keys["receive now"], Existed: true}) {
		t.Fatalf("reset receive = %+v: want the key of the mailbox after the alias", res)
	}
	if exists("receive now") || !exists("receive raw") {
		t.Errorf("after reset receive: now %v raw %v", exists("receive now"), exists("receive raw"))
	}
	if res, _ := h.Reset(ctx, "info@a.test", true, true); len(res.Deleted) != 2 || res.Deleted[0].Existed || res.Deleted[1].Existed {
		t.Errorf("second reset = %+v, want both keys reported absent", res)
	}
	if _, err := h.Reset(ctx, "info@a.test", false, false); !IsBadRequest(err) {
		t.Errorf("reset without a direction: %v", err)
	}
	al.mu.Lock()
	al.err = errors.New("down")
	al.mu.Unlock()
	if _, err := h.Reset(ctx, "new@a.test", false, true); err == nil {
		t.Error("reset receive with an unknown alias answer: no error")
	}
}

func TestStatsSeries(t *testing.T) {
	fc := &fakeCounter{res: counter.Result{Allowed: true}}
	h, _, _ := newHandler(t, "", fc)
	var cs connState
	_ = h.Handle(context.Background(), sendReq("RCPT"), &cs)
	st, err := h.Stats(time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	rows := st.Series["requests_total"]
	if len(rows) != 1 || rows[0].Value != 1 || rows[0].Labels["direction"] != "send" || rows[0].Labels["result"] != "allowed" {
		t.Fatalf("requests_total = %+v", rows)
	}
	if _, ok := st.Series["request_duration_seconds"]; ok {
		t.Error("the histogram is in the stats")
	}
	if _, ok := st.Series["conn_open"]; !ok {
		t.Error("conn_open is missing")
	}
}

// Status and reset when Redis fails, when the database fails and for a
// user that is not an address.
func TestStatusAndResetErrors(t *testing.T) {
	al := &aliasMap{rows: map[string][]string{"l1@a.test": {"l2@a.test"}, "l2@a.test": {"l1@a.test"}}}
	recv := &fakeCounter{}
	h, _, _ := receiveHandler(t, "", nil, al, recv)
	send := &fakeCounter{err: errors.New("redis down")}
	h.send = send
	if _, err := h.Status(context.Background(), "a@b.test"); err == nil {
		t.Error("status with Redis down: no error")
	}
	if _, err := h.Reset(context.Background(), "a@b.test", true, false); err == nil {
		t.Error("reset send with Redis down: no error")
	}
	if _, err := h.Reset(context.Background(), "a b", true, false); !IsBadRequest(err) {
		t.Errorf("reset of a bad user: %v", err)
	}
	h.send = &fakeCounter{}
	recv.err = errors.New("redis down")
	if _, err := h.Reset(context.Background(), "a@b.test", false, true); err == nil {
		t.Error("reset receive with Redis down: no error")
	}
	recv.err = nil
	// A loop: the receive side counts on the alias row and says why.
	st, err := h.Status(context.Background(), "l1@a.test")
	if err != nil || st.Receive.Key != "l1@a.test" || !strings.Contains(st.Receive.Error, "alias loop") {
		t.Errorf("status of a loop = %+v, %v", st.Receive, err)
	}
	// A failed limits query is reported in the direction it touched.
	h2, _, _ := sqlHandler(t, "", fakeSource{err: errors.New("db down")}, &fakeCounter{})
	if st, err := h2.Status(context.Background(), "a@b.test"); err != nil || st.Send.Error == "" || st.Send.Applies != "global" {
		t.Errorf("status with the database down = %+v, %v", st.Send, err)
	}
}
