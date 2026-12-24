package server

import (
	"bufio"
	"bytes"
	"context"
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
	c, err := config.Parse([]byte("redis_addr: redis://127.0.0.1:6379/0\n" + extra))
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
	return NewHandler(cfg, fc, limits.NewResolver(nil, cfg.SendLimit, 0), m, log), m, lb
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
	fc := &fakeCounter{res: counter.Result{Allowed: false, Used: 50, FirstRefusal: true, HourEnd: time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)}}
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
		{"receive context, not served in step 1", func() policy.Request { r := sendReq("RCPT"); r["policy_context"] = "receive"; return r }()},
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
			for _, label := range []string{"send", "unknown"} {
				for _, st := range []string{"DATA", "MAIL", "RCPT"} {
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
		now := time.Unix(0, 0)
		h.errLog.now = func() time.Time { return now }
		var cs connState
		for i := 0; i < 3; i++ {
			if a := h.Handle(context.Background(), sendReq("END-OF-MESSAGE"), &cs); a != tc.want {
				t.Fatalf("on_redis_error %s: %q, want %q", tc.key, a, tc.want)
			}
		}
		if n := lb.count("level=ERROR"); n != 1 {
			t.Fatalf("%d ERROR lines in one error_log_interval, want 1", n)
		}
		now = now.Add(60 * time.Second)
		_ = h.Handle(context.Background(), sendReq("RCPT"), &cs)
		if n := lb.count("level=ERROR"); n != 2 {
			t.Fatalf("%d ERROR lines after error_log_interval, want 2", n)
		}
		if v := testutil.ToFloat64(m.BackendErrors.WithLabelValues("redis")); v != 4 {
			t.Fatalf("backend errors = %v, want 4", v)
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
	srv := New(cfg, NewHandler(cfg, fc, limits.NewResolver(nil, cfg.SendLimit, 0), m, log), m, log)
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
	c := counter.New(rdb, prefix, "send", 5*time.Second)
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
	return NewHandler(cfg, fc, limits.NewResolver(src, cfg.SendLimit, cfg.SQLCacheTTL.D()), m, log), m, lb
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
