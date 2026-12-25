package counter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// These tests run on a real Redis: POLICYD_TEST_REDIS is its URL, a database
// the tests may empty. CI sets POLICYD_REQUIRE_REDIS=1, so a missing Redis
// fails there instead of skipping.
func testRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	url := os.Getenv("POLICYD_TEST_REDIS")
	if url == "" {
		if os.Getenv("POLICYD_REQUIRE_REDIS") == "1" {
			t.Fatal("POLICYD_TEST_REDIS is not set and POLICYD_REQUIRE_REDIS=1")
		}
		t.Skip("POLICYD_TEST_REDIS is not set")
	}
	rdb, err := NewClient(ClientOptions{Addr: url, OpTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// prefix gives each test its own keys.
func prefix(t *testing.T) string {
	return "test:" + t.Name() + ":" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
}

func fixed(t time.Time) Clock { return func() time.Time { return t } }

var at1030 = time.Date(2026, 12, 24, 10, 30, 0, 0, time.UTC)

// hour is the window of most tests; the tests that wait for the end of a
// window use short.
const (
	hour  = time.Hour
	short = 300 * time.Millisecond
)

// newC is a send Counter with window w on the clock now.
func newC(rdb redis.UniversalClient, p string, w time.Duration, now Clock) *Counter {
	return New(rdb, p, "send", w, 2*time.Second).WithClock(now)
}

// splitHook sends the commands of a pipeline one by one and calls between
// once, after the command whose name is after: it puts a step of another
// client between two commands of one pipeline.
type splitHook struct {
	after   string
	between func()
	done    bool
}

func (h *splitHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *splitHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}
func (h *splitHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		var first error
		for _, c := range cmds {
			if err := next(ctx, []redis.Cmder{c}); err != nil && first == nil {
				first = err
			}
			if !h.done && c.Name() == h.after {
				h.done = true
				h.between()
			}
		}
		return first
	}
}

func TestAddUpToTheLimit(t *testing.T) {
	rdb := testRedis(t)
	c := newC(rdb, prefix(t), hour, fixed(at1030))
	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		r, err := c.Add(ctx, "a@x", 1, 3)
		if err != nil || !r.Allowed || r.Used != int64(i) {
			t.Fatalf("add %d = %+v, %v", i, r, err)
		}
	}
	r, err := c.Add(ctx, "a@x", 1, 3)
	if err != nil || r.Allowed || r.Used != 3 || !r.FirstRefusal {
		t.Fatalf("4th add = %+v, %v; want refused, used 3, first refusal", r, err)
	}
	r, _ = c.Add(ctx, "a@x", 1, 3)
	if r.Allowed || r.FirstRefusal {
		t.Fatalf("5th add = %+v; want refused, not the first refusal", r)
	}
	// A message that does not fit as a whole is refused as a whole.
	c2 := newC(rdb, prefix(t), hour, fixed(at1030))
	if r, _ := c2.Add(ctx, "b@x", 2, 3); !r.Allowed {
		t.Fatalf("2 of 3 = %+v", r)
	}
	if r, _ := c2.Add(ctx, "b@x", 2, 3); r.Allowed || r.Used != 2 {
		t.Fatalf("2 more of 3 = %+v; want refused with used 2", r)
	}
	if got, _ := rdb.Get(ctx, c2.keysOf("b@x").count).Int64(); got != 2 {
		t.Fatalf("stored count after a refusal = %d, want 2", got)
	}
}

// The key names no hour: the mailbox and the direction only.
func TestKeyHasNoHour(t *testing.T) {
	c := New(nil, "p:", "receive", hour, time.Second)
	if k := c.keysOf("a@x"); k.count != "p:receive:a@x" || k.logged != "p:logged:receive:a@x" {
		t.Fatalf("keys = %+v", k)
	}
}

func TestCheckReadsWithoutWriting(t *testing.T) {
	rdb := testRedis(t)
	c := newC(rdb, prefix(t), hour, fixed(at1030))
	ctx := context.Background()
	if r, err := c.Check(ctx, "a@x", 2); err != nil || !r.Allowed || r.Used != 0 || !r.WindowEnd.IsZero() {
		t.Fatalf("check with no window = %+v, %v; want allowed, used 0, no window end", r, err)
	}
	if n, _ := rdb.Exists(ctx, c.keysOf("a@x").count).Result(); n != 0 {
		t.Fatal("Check created the count key")
	}
	_, _ = c.Add(ctx, "a@x", 2, 2)
	r, err := c.Check(ctx, "a@x", 2)
	if err != nil || r.Allowed || r.Used != 2 || !r.FirstRefusal {
		t.Fatalf("check at the limit = %+v, %v", r, err)
	}
	if got, _ := rdb.Get(ctx, c.keysOf("a@x").count).Int64(); got != 2 {
		t.Fatalf("Check changed the count to %d", got)
	}
}

// Two policyd instances with their own Redis clients on one Redis.
func TestTwoInstancesNeverAllowMoreThanTheLimit(t *testing.T) {
	rdb1 := testRedis(t)
	rdb2 := testRedis(t)
	p := prefix(t)
	a := newC(rdb1, p, hour, fixed(at1030))
	b := newC(rdb2, p, hour, fixed(at1030))
	const limit, requests = 100, 400
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		c := a
		if i%2 == 1 {
			c = b
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := c.Add(context.Background(), "a@x", 1, limit)
			if err != nil {
				t.Error(err)
				return
			}
			if r.Allowed {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	got, err := rdb1.Get(context.Background(), a.keysOf("a@x").count).Int64()
	if err != nil {
		t.Fatal(err)
	}
	if allowed.Load() > limit {
		t.Fatalf("allowed %d of %d with limit %d", allowed.Load(), requests, limit)
	}
	if got != allowed.Load() {
		t.Fatalf("stored count %d, allowed %d: every refusal must be taken back", got, allowed.Load())
	}
	// With nothing in flight the rest of the limit is free again.
	for allowed.Load() < limit {
		r, err := a.Add(context.Background(), "a@x", 1, limit)
		if err != nil || !r.Allowed {
			t.Fatalf("add below the limit after the burst = %+v, %v", r, err)
		}
		allowed.Add(1)
	}
	if r, _ := b.Add(context.Background(), "a@x", 1, limit); r.Allowed {
		t.Fatal("add past the limit was allowed")
	}
}

// The window starts at the first message and lasts the window: the 4th
// message inside it is refused, wherever the clock hours fall. The clock
// moves from 10:30 past 11:00 to 11:29; the window of one hour is still open.
func TestFourthInsideTheWindowIsRefused(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	now := at1030
	c := newC(rdb, prefix(t), hour, func() time.Time { return now })
	for i, at := range []time.Time{at1030, at1030.Add(15 * time.Minute), at1030.Add(40 * time.Minute)} {
		now = at
		if r, err := c.Add(ctx, "a@x", 1, 3); err != nil || !r.Allowed {
			t.Fatalf("message %d at %s = %+v, %v", i+1, at.Format("15:04"), r, err)
		}
	}
	now = at1030.Add(59 * time.Minute)
	r, err := c.Add(ctx, "a@x", 1, 3)
	if err != nil || r.Allowed || r.Used != 3 {
		t.Fatalf("4th at 11:29 = %+v, %v; want refused, used 3", r, err)
	}
	// free again comes from the lifetime of the key, not from a clock hour.
	d, _ := rdb.PTTL(ctx, c.keysOf("a@x").count).Result()
	if want := now.Add(d); r.WindowEnd.Sub(want).Abs() > time.Second {
		t.Fatalf("window end %v, want now + PTTL %v", r.WindowEnd, want)
	}
}

// A clock hour changes nothing: the count made at 10:59:59 still applies
// at 11:00:01.
func TestClockHourChangesNothing(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 10, 59, 59, 0, time.UTC)
	c := newC(rdb, prefix(t), hour, func() time.Time { return now })
	if r, _ := c.Add(ctx, "a@x", 3, 3); !r.Allowed {
		t.Fatalf("fill at 10:59:59 = %+v", r)
	}
	now = time.Date(2026, 12, 24, 11, 0, 1, 0, time.UTC)
	r, err := c.Add(ctx, "a@x", 1, 3)
	if err != nil || r.Allowed || r.Used != 3 {
		t.Fatalf("at 11:00:01 = %+v, %v; want refused with used 3", r, err)
	}
	if want := now.Add(hour); r.WindowEnd.Sub(want).Abs() > 2*time.Second {
		t.Fatalf("window end %v, want about %v (one window after 10:59:59)", r.WindowEnd, want)
	}
}

// After the end of the window the first message opens a new one.
func TestNewWindowAfterTheEnd(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	c := New(rdb, prefix(t), "send", short, 2*time.Second)
	if r, _ := c.Add(ctx, "a@x", 3, 3); !r.Allowed {
		t.Fatalf("fill = %+v", r)
	}
	if r, _ := c.Add(ctx, "a@x", 1, 3); r.Allowed {
		t.Fatalf("over the limit inside the window = %+v", r)
	}
	time.Sleep(short + 100*time.Millisecond)
	r, err := c.Add(ctx, "a@x", 1, 3)
	if err != nil || !r.Allowed || r.Used != 1 {
		t.Fatalf("after the window = %+v, %v; want allowed with used 1", r, err)
	}
	if d, _ := rdb.PTTL(ctx, c.keysOf("a@x").count).Result(); d <= 0 || d > short {
		t.Fatalf("PTTL of the new window = %v, want up to %v", d, short)
	}
}

func TestEveryKeyHasALifetime(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	c := newC(rdb, prefix(t), hour, fixed(at1030))
	k := c.keysOf("a@x")
	_, _ = c.Add(ctx, "a@x", 1, 1)
	_, _ = c.Add(ctx, "a@x", 1, 1) // refused: DECRBY and the logged flag
	for _, key := range []string{k.count, k.logged} {
		d, err := rdb.PTTL(ctx, key).Result()
		if err != nil || d <= hour-time.Minute || d > hour {
			t.Fatalf("PTTL %s = %v, %v; want about one window", key, d, err)
		}
	}
}

// A pod that stops after the first command of the pipeline leaves the key
// that SET NX made: it holds 0 and expires. Only the first command is sent
// here, as a pod that died before INCRBY.
func TestPodStoppedBeforeIncrbyLeavesAnExpiringKey(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	c := newC(rdb, prefix(t), hour, fixed(at1030))
	k := c.keysOf("a@x")
	if err := rdb.SetArgs(ctx, k.count, 0, redis.SetArgs{Mode: "NX", TTL: hour}).Err(); err != nil {
		t.Fatal(err)
	}
	if d, _ := rdb.PTTL(ctx, k.count).Result(); d <= 0 {
		t.Fatalf("PTTL after the half pipeline = %v, want a lifetime", d)
	}
	r, err := c.Add(ctx, "a@x", 1, 5)
	if err != nil || !r.Allowed || r.Used != 1 {
		t.Fatalf("add after the half pipeline = %+v, %v", r, err)
	}
}

// The key goes away between SET NX and INCRBY (it expired, or a reset
// deleted it): INCRBY makes it again without a lifetime, and Add gives it
// one.
func TestKeyGoneBetweenSetAndIncrbyGetsALifetime(t *testing.T) {
	rdb := testRedis(t)
	other := testRedis(t)
	ctx := context.Background()
	p := prefix(t)
	key := p + "send:a@x"
	rdb.AddHook(&splitHook{after: "set", between: func() { _ = other.Del(ctx, key).Err() }})
	c := newC(rdb, p, hour, fixed(at1030))
	r, err := c.Add(ctx, "a@x", 1, 5)
	if err != nil || !r.Allowed || r.Used != 1 {
		t.Fatalf("add = %+v, %v", r, err)
	}
	d, err := other.PTTL(ctx, key).Result()
	if err != nil || d <= hour-time.Minute || d > hour {
		t.Fatalf("PTTL = %v, %v; want one window, never no lifetime", d, err)
	}
	if r.WindowEnd.IsZero() {
		t.Fatal("no window end for a key that has one")
	}
}

// The key expired between INCRBY and DECRBY: DECRBY makes a key that holds
// -1. It must not stay, with or without a lifetime: after the refusal there
// is no counter, and the next message opens a window from zero.
func TestDecrbyAfterExpiryLeavesNoKey(t *testing.T) {
	rdb := testRedis(t)
	other := testRedis(t)
	ctx := context.Background()
	p := prefix(t)
	key := p + "send:a@x"
	c := newC(rdb, p, hour, fixed(at1030))
	_, _ = c.Add(ctx, "a@x", 1, 1)
	rdb.AddHook(&splitHook{after: "pttl", between: func() { _ = other.Del(ctx, key).Err() }})
	r, err := c.Add(ctx, "a@x", 1, 1)
	if err != nil || r.Allowed {
		t.Fatalf("add over the limit = %+v, %v", r, err)
	}
	if n, err := other.Exists(ctx, key).Result(); err != nil || n != 0 {
		t.Fatalf("after DECRBY on an expired key: key exists %d, %v; want no key", n, err)
	}
	r, err = c.Add(ctx, "a@x", 1, 1)
	if err != nil || !r.Allowed || r.Used != 1 {
		t.Fatalf("next message = %+v, %v; want a new window with used 1", r, err)
	}
	if d, _ := other.PTTL(ctx, key).Result(); d <= hour-time.Minute || d > hour {
		t.Fatalf("PTTL of the new window = %v, want one window", d)
	}
}

// The lifetime is the window, whatever the clock of the pod says: a pod
// whose clock is years off still writes keys that live one window.
func TestLifetimeDoesNotDependOnTheClock(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	past := time.Date(2020, 1, 1, 10, 59, 0, 0, time.UTC)
	c := newC(rdb, prefix(t), hour, fixed(past))
	if r, err := c.Add(ctx, "a@x", 1, 5); err != nil || !r.Allowed {
		t.Fatalf("add = %+v, %v", r, err)
	}
	d, err := rdb.PTTL(ctx, c.keysOf("a@x").count).Result()
	if err != nil || d <= hour-time.Minute || d > hour {
		t.Fatalf("PTTL = %v, %v; want one window", d, err)
	}
}

func TestRedisDownIsAnError(t *testing.T) {
	rdb, err := NewClient(ClientOptions{Addr: "redis://127.0.0.1:1/0", OpTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()
	c := New(rdb, "test:", "send", hour, 200*time.Millisecond)
	if _, err := c.Add(context.Background(), "a@x", 1, 5); err == nil {
		t.Fatal("Add with Redis down = nil error")
	}
	if _, err := c.Check(context.Background(), "a@x", 5); err == nil {
		t.Fatal("Check with Redis down = nil error")
	}
}

func TestClientOptions(t *testing.T) {
	if _, err := NewClient(ClientOptions{Addr: "not a url"}); err == nil {
		t.Fatal("bad redis_addr accepted")
	}
	if _, err := NewClient(ClientOptions{Addr: "redis://:s3cret@127.0.0.1:bad/0"}); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("bad redis_addr error = %v: want an error without the password", err)
	}
	// The pool is conn_max connections, commands and pipelines alike, and a
	// request waits redis_op_timeout for one; in both client forms.
	for _, o := range []ClientOptions{
		{Addr: "redis://127.0.0.1:6379/3", Password: "fromkey", OpTimeout: time.Second, PoolSize: 1024},
		{Addr: "redis://127.0.0.1:6379/3", Password: "fromkey", OpTimeout: time.Second, PoolSize: 1024,
			SentinelAddrs: []string{"127.0.0.1:26379"}, SentinelMaster: "m"},
	} {
		c, err := NewClient(o)
		if err != nil {
			t.Fatal(err)
		}
		got := c.(*redis.Client).Options()
		if got.Password != "fromkey" || got.DB != 3 || got.ReadTimeout != time.Second || got.MaxRetries > 0 || got.DialerRetries != 1 {
			t.Errorf("sentinel %v: password %q db %d read %v retries %d dial %d", o.SentinelAddrs, got.Password, got.DB, got.ReadTimeout, got.MaxRetries, got.DialerRetries)
		}
		if got.PoolSize != 1024 || got.PoolTimeout != time.Second || got.PipelinePoolSize >= 0 {
			t.Errorf("sentinel %v: pool %d wait %v pipeline pool %d, want 1024, 1s and none", o.SentinelAddrs, got.PoolSize, got.PoolTimeout, got.PipelinePoolSize)
		}
		_ = c.Close()
	}
}

// Peek reads the count of the current window and changes nothing; Reset
// deletes that one key and nothing else.
func TestPeekAndReset(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	p := prefix(t)
	c := newC(rdb, p, hour, fixed(at1030))
	if u, err := c.Peek(ctx, "a@b"); err != nil || u.Used != 0 || u.Key != p+"send:a@b" || !u.WindowEnd.IsZero() {
		t.Fatalf("peek of nothing = %+v, %v", u, err)
	}
	if _, err := c.Add(ctx, "a@b", 3, 10); err != nil {
		t.Fatal(err)
	}
	other := p + "receive:a@b"
	_ = rdb.Set(ctx, other, 7, time.Hour).Err()
	defer rdb.Del(ctx, other)
	u, _ := c.Peek(ctx, "a@b")
	if d, _ := rdb.PTTL(ctx, u.Key).Result(); u.Used != 3 || u.WindowEnd.Sub(at1030.Add(d)).Abs() > time.Second {
		t.Fatalf("peek = %+v, want 3 and the end of the window from PTTL %v", u, d)
	}
	if u, _ := c.Peek(ctx, "a@b"); u.Used != 3 {
		t.Fatalf("a second peek = %+v: peek must not change the count", u)
	}
	u, existed, err := c.Reset(ctx, "a@b")
	if err != nil || !existed || u.Key != p+"send:a@b" {
		t.Fatalf("reset = %+v %v %v", u, existed, err)
	}
	if n, _ := rdb.Exists(ctx, u.Key).Result(); n != 0 {
		t.Fatal("the key of the window is still there")
	}
	if v, _ := rdb.Get(ctx, other).Int(); v != 7 {
		t.Fatalf("the other direction = %d, want 7 kept", v)
	}
	if _, existed, _ := c.Reset(ctx, "a@b"); existed {
		t.Fatal("a second reset found a key")
	}
	if r, _ := c.Add(ctx, "a@b", 1, 10); !r.Allowed || r.Used != 1 {
		t.Fatalf("add after reset = %+v; want a new window with used 1", r)
	}
	if _, _, err := c.Reset(ctx, "a@b"); err != nil {
		t.Fatal(err)
	}
	down := New(redisDown(t), p, "send", hour, 200*time.Millisecond)
	if _, err := down.Peek(ctx, "a@b"); err == nil {
		t.Error("peek without Redis: no error")
	}
	if _, _, err := down.Reset(ctx, "a@b"); err == nil {
		t.Error("reset without Redis: no error")
	}
}

func redisDown(t *testing.T) redis.UniversalClient {
	t.Helper()
	rdb, err := NewClient(ClientOptions{Addr: "redis://127.0.0.1:1/0", OpTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// failHook answers the commands named in fail with an error instead of
// sending them, one by one and in pipelines. With onKey set, only commands
// on a key that has onKey in it fail. A pipeline answers with the first
// error in the order of its commands, as go-redis does.
type failHook struct {
	fail  map[string]bool
	onKey string
}

func (h *failHook) hit(c redis.Cmder) bool {
	if !h.fail[c.Name()] {
		return false
	}
	if h.onKey == "" {
		return true
	}
	a := c.Args()
	return len(a) > 1 && strings.Contains(fmt.Sprint(a[1]), h.onKey)
}

var errInjected = errors.New("injected")

func (h *failHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *failHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, c redis.Cmder) error {
		if h.hit(c) {
			c.SetErr(errInjected)
			return errInjected
		}
		return next(ctx, c)
	}
}
func (h *failHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		var send []redis.Cmder
		for _, c := range cmds {
			if h.hit(c) {
				c.SetErr(errInjected)
				continue
			}
			send = append(send, c)
		}
		if len(send) > 0 {
			_ = next(ctx, send)
		}
		for _, c := range cmds {
			if err := c.Err(); err != nil {
				return err
			}
		}
		return nil
	}
}

// Each Redis command that fails makes the call fail with the name of its
// step; none is taken as a count. The setup puts the key in the state that
// reaches the command: present, so SET NX answers nil first and the
// pipeline error does not tell; without a lifetime; or not a number.
func TestEachFailedCommandIsAnError(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		setup func(rdb redis.UniversalClient, key string) // before the hook
		fail  []string
		onKey string
		call  string // add, add-over, check, check-over
		want  string
	}{
		{name: "incrby after SET NX nil", setup: withTTL(1), fail: []string{"incrby"}, call: "add", want: "counter: incrby"},
		{name: "pttl after SET NX nil", setup: withTTL(1), fail: []string{"pttl"}, call: "add", want: "counter: incrby"},
		{name: "pexpire of a key without a lifetime", setup: noTTL(1), fail: []string{"pexpire"}, call: "add", want: "counter: incrby"},
		{name: "decrby over the limit", setup: withTTL(1), fail: []string{"decrby"}, call: "add-over", want: "counter: decrby"},
		{name: "logged flag at add", setup: withTTL(1), fail: []string{"set"}, onKey: ":logged:", call: "add-over", want: "counter: set nx"},
		{name: "logged flag at check", setup: withTTL(1), fail: []string{"set"}, onKey: ":logged:", call: "check-over", want: "counter: set nx"},
		{name: "get of a value that is not a number", setup: func(rdb redis.UniversalClient, key string) {
			_ = rdb.Set(ctx, key, "x", hour).Err()
		}, call: "check", want: "counter: get"},
		{name: "pttl after GET nil", fail: []string{"pttl"}, call: "check", want: "counter: pttl"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rdb := testRedis(t)
			p := prefix(t)
			c := newC(rdb, p, hour, fixed(at1030))
			key := c.keysOf("a@x").count
			if tc.setup != nil {
				tc.setup(rdb, key)
			}
			defer rdb.Del(ctx, key, c.keysOf("a@x").logged)
			fh := &failHook{fail: map[string]bool{}, onKey: tc.onKey}
			for _, n := range tc.fail {
				fh.fail[n] = true
			}
			rdb.AddHook(fh)
			var err error
			switch tc.call {
			case "add":
				_, err = c.Add(ctx, "a@x", 1, 10)
			case "add-over":
				_, err = c.Add(ctx, "a@x", 1, 1)
			case "check":
				_, err = c.Check(ctx, "a@x", 10)
			case "check-over":
				_, err = c.Check(ctx, "a@x", 1)
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || !errors.Is(err, errInjected) && tc.fail != nil {
				t.Fatalf("err = %v, want %q from the injected failure", err, tc.want)
			}
		})
	}
}

// The key went away before DECRBY and the DEL of the key DECRBY made fails:
// an error, not a count.
func TestDeleteOfTheNegativeKeyFails(t *testing.T) {
	rdb := testRedis(t)
	other := testRedis(t)
	ctx := context.Background()
	p := prefix(t)
	key := p + "send:a@x"
	c := newC(rdb, p, hour, fixed(at1030))
	_, _ = c.Add(ctx, "a@x", 1, 1)
	defer other.Del(ctx, key)
	rdb.AddHook(&splitHook{after: "pttl", between: func() { _ = other.Del(ctx, key).Err() }})
	rdb.AddHook(&failHook{fail: map[string]bool{"del": true}})
	if _, err := c.Add(ctx, "a@x", 1, 1); err == nil || !strings.Contains(err.Error(), "counter: decrby") {
		t.Fatalf("err = %v, want counter: decrby", err)
	}
}

func withTTL(v int64) func(redis.UniversalClient, string) {
	return func(rdb redis.UniversalClient, key string) { _ = rdb.Set(context.Background(), key, v, hour).Err() }
}

func noTTL(v int64) func(redis.UniversalClient, string) {
	return func(rdb redis.UniversalClient, key string) { _ = rdb.Set(context.Background(), key, v, 0).Err() }
}

// A reset deletes the flag of the first refusal with the count: after it,
// the mailbox reaches the limit again and that refusal is the first one
// again, logged at INFO.
func TestResetClearsTheFirstRefusal(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	c := newC(rdb, prefix(t), hour, fixed(at1030))
	k := c.keysOf("a@x")
	_, _ = c.Add(ctx, "a@x", 1, 1)
	if r, _ := c.Add(ctx, "a@x", 1, 1); r.Allowed || !r.FirstRefusal {
		t.Fatalf("first refusal = %+v", r)
	}
	if _, existed, err := c.Reset(ctx, "a@x"); err != nil || !existed {
		t.Fatalf("reset = %v, %v", existed, err)
	}
	if n, _ := rdb.Exists(ctx, k.count, k.logged).Result(); n != 0 {
		t.Fatalf("after reset %d of the count and the flag are left, want none", n)
	}
	_, _ = c.Add(ctx, "a@x", 1, 1)
	r, err := c.Add(ctx, "a@x", 1, 1)
	if err != nil || r.Allowed || !r.FirstRefusal {
		t.Fatalf("refusal after reset = %+v, %v; want refused and the first refusal", r, err)
	}
	if r, _ := c.Check(ctx, "a@x", 1); r.FirstRefusal {
		t.Fatalf("a later refusal = %+v; want not the first", r)
	}
}
