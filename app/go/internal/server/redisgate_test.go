package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/yarilomail/policyd/internal/counter"
)

// gateHandler is a send handler with redis_retry_after 10s and a clock the
// test moves.
func gateHandler(t *testing.T, fc *fakeCounter) (*Handler, *Metrics, *logBuf, *time.Time) {
	t.Helper()
	h, m, lb := newHandler(t, "redis_retry_after: 10s\n", fc)
	now := time.Unix(1000, 0)
	h.gate.now = func() time.Time { return now }
	h.errLog.now = func() time.Time { return now }
	return h, m, lb, &now
}

func (f *fakeCounter) setErr(err error) { f.mu.Lock(); f.err = err; f.mu.Unlock() }
func (f *fakeCounter) n() int           { f.mu.Lock(); defer f.mu.Unlock(); return len(f.calls) }

func TestRedisGateWindowAndProbe(t *testing.T) {
	fc := &fakeCounter{err: errors.New("redis down")}
	h, m, lb, now := gateHandler(t, fc)
	var cs connState
	rcpt := func() string { return h.Handle(context.Background(), sendReq("RCPT"), &cs) }

	// The failure opens the window: one Redis call, one ERROR line.
	if a := rcpt(); a != "DUNNO" {
		t.Fatalf("first request = %q", a)
	}
	// In the window Redis is not called, also at its last nanosecond.
	for _, d := range []time.Duration{0, time.Second, 10*time.Second - 1} {
		*now = time.Unix(1000, 0).Add(d)
		if a := rcpt(); a != "DUNNO" {
			t.Fatalf("in the window at +%v = %q", d, a)
		}
	}
	if fc.n() != 1 {
		t.Fatalf("Redis calls in the window = %d, want 1", fc.n())
	}
	if v := testutil.ToFloat64(m.RedisSkipped); v != 3 {
		t.Fatalf("skipped = %v, want 3", v)
	}

	// After the window one request tries again. It fails: the window opens
	// again from now, with no new ERROR line.
	*now = time.Unix(1010, 0)
	_ = rcpt()
	if fc.n() != 2 {
		t.Fatalf("Redis calls after the window = %d, want 2", fc.n())
	}
	*now = time.Unix(1019, 0)
	_ = rcpt()
	if fc.n() != 2 {
		t.Fatalf("a failed probe did not open the window again: %d calls", fc.n())
	}
	if n := lb.count("level=ERROR"); n != 1 {
		t.Fatalf("ERROR lines in one error_log_interval = %d, want 1", n)
	}

	// Redis still fails after error_log_interval (60s): the next failed
	// probe logs a second ERROR line, the one after it in the same interval
	// does not.
	*now = time.Unix(1061, 0)
	_ = rcpt()
	if fc.n() != 3 {
		t.Fatalf("Redis calls at the probe after the interval = %d, want 3", fc.n())
	}
	if n := lb.count("redis still fails"); n != 1 {
		t.Fatalf("ERROR lines of a failed probe after error_log_interval = %d, want 1", n)
	}
	*now = time.Unix(1071, 0)
	_ = rcpt()
	if fc.n() != 4 || lb.count("level=ERROR") != 2 {
		t.Fatalf("a probe in the same interval: %d calls, %d ERROR lines, want 4 and 2", fc.n(), lb.count("level=ERROR"))
	}

	// Redis answers again: the probe succeeds, one INFO line, and each
	// request after it calls Redis.
	fc.setErr(nil)
	fc.res = counter.Result{Allowed: true}
	*now = time.Unix(1081, 0)
	for i := 0; i < 3; i++ {
		if a := rcpt(); a != "DUNNO" {
			t.Fatalf("after the recovery = %q", a)
		}
	}
	if fc.n() != 7 {
		t.Fatalf("Redis calls after the recovery = %d, want 7", fc.n())
	}
	if n := lb.count("redis answers again"); n != 1 {
		t.Fatalf("INFO lines for the recovery = %d, want 1", n)
	}
	if v := testutil.ToFloat64(m.Requests.WithLabelValues("send", "RCPT", "allowed")); v != 3 {
		t.Fatalf("allowed after the recovery = %v, want 3", v)
	}

	// A second outage opens the window with its own ERROR line, also inside
	// error_log_interval of the last one, and starts a new interval.
	fc.setErr(errors.New("redis down"))
	*now = time.Unix(1130, 0)
	_ = rcpt()
	if n := lb.count("level=ERROR"); n != 3 {
		t.Fatalf("ERROR lines after a second outage = %d, want 3", n)
	}
	*now = time.Unix(1140, 0)
	_ = rcpt()
	if n := lb.count("level=ERROR"); n != 3 {
		t.Fatalf("a failed probe 10s after the opening logged ERROR: %d lines", n)
	}
}

// While the probe is out, the other requests still skip Redis: one probe at
// a time.
func TestRedisGateOneProbe(t *testing.T) {
	g := newRedisGate(10 * time.Second)
	now := time.Unix(0, 0)
	g.now = func() time.Time { return now }
	if call, probe := g.enter(); !call || probe {
		t.Fatalf("closed gate: call=%v probe=%v", call, probe)
	}
	g.done(false, errors.New("down"), false)
	now = now.Add(10 * time.Second)
	if call, probe := g.enter(); !call || !probe {
		t.Fatalf("after the window: call=%v probe=%v, want a probe", call, probe)
	}
	if call, _ := g.enter(); call {
		t.Fatal("a second request called Redis while the probe was out")
	}
	opened, closed := g.done(true, nil, false)
	if opened || !closed {
		t.Fatalf("probe success: opened=%v closed=%v", opened, closed)
	}
	if call, probe := g.enter(); !call || probe {
		t.Fatalf("after the probe: call=%v probe=%v", call, probe)
	}
}

// A request that its own context cut says nothing about Redis: it does not
// open the gate, and a cut probe lets the next request probe.
func TestRedisGateAborted(t *testing.T) {
	fc := &fakeCounter{err: context.Canceled}
	h, m, lb, now := gateHandler(t, fc)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var cs connState
	_ = h.Handle(ctx, sendReq("RCPT"), &cs)
	_ = h.Handle(ctx, sendReq("RCPT"), &cs)
	if fc.n() != 2 {
		t.Fatalf("Redis calls = %d, want 2: a cut request must not open the gate", fc.n())
	}
	if n := lb.count("level=ERROR"); n != 0 {
		t.Fatalf("ERROR lines for cut requests = %d", n)
	}
	if v := testutil.ToFloat64(m.RedisSkipped); v != 0 {
		t.Fatalf("skipped = %v", v)
	}

	g := h.gate
	g.done(false, errors.New("down"), false)
	*now = now.Add(10 * time.Second)
	if _, probe := g.enter(); !probe {
		t.Fatal("no probe after the window")
	}
	g.done(true, context.Canceled, true)
	if call, probe := g.enter(); !call || !probe {
		t.Fatalf("after a cut probe: call=%v probe=%v, want a new probe", call, probe)
	}
}

// The receive side goes through the same gate.
func TestRedisGateReceive(t *testing.T) {
	fc := &fakeCounter{err: errors.New("redis down")}
	h, m, _ := receiveHandler(t, "on_redis_error: defer\nredis_retry_after: 10s\n", nil, &aliasMap{}, fc)
	var cs connState
	for i := 0; i < 3; i++ {
		if a := h.Handle(context.Background(), rcptReq("a@b.test"), &cs); a != "451 4.3.0 Rate limit service unavailable" {
			t.Fatalf("receive with Redis down = %q", a)
		}
	}
	if fc.n() != 1 {
		t.Fatalf("Redis calls = %d, want 1", fc.n())
	}
	if v := testutil.ToFloat64(m.RedisSkipped); v != 2 {
		t.Fatalf("skipped = %v, want 2", v)
	}
}

// Many requests at once on an open gate: none calls Redis, and after the
// window exactly one does.
func TestRedisGateConcurrent(t *testing.T) {
	g := newRedisGate(10 * time.Second)
	var mu sync.Mutex
	now := time.Unix(0, 0)
	g.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	g.done(false, errors.New("down"), false)
	mu.Lock()
	now = now.Add(10 * time.Second)
	mu.Unlock()
	var wg sync.WaitGroup
	var calls, probes int
	var cmu sync.Mutex
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			call, probe := g.enter()
			cmu.Lock()
			if call {
				calls++
			}
			if probe {
				probes++
			}
			cmu.Unlock()
		}()
	}
	wg.Wait()
	if calls != 1 || probes != 1 {
		t.Fatalf("calls=%d probes=%d, want 1 and 1", calls, probes)
	}
}
