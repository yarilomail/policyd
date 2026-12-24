package counter

import (
	"context"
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

func TestAddUpToTheLimit(t *testing.T) {
	rdb := testRedis(t)
	c := New(rdb, prefix(t), "send", 2*time.Second).WithClock(fixed(at1030))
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
	c2 := New(rdb, prefix(t), "send", 2*time.Second).WithClock(fixed(at1030))
	if r, _ := c2.Add(ctx, "b@x", 2, 3); !r.Allowed {
		t.Fatalf("2 of 3 = %+v", r)
	}
	if r, _ := c2.Add(ctx, "b@x", 2, 3); r.Allowed || r.Used != 2 {
		t.Fatalf("2 more of 3 = %+v; want refused with used 2", r)
	}
	if got, _ := rdb.Get(ctx, c2.hourOf("b@x", at1030).count).Int64(); got != 2 {
		t.Fatalf("stored count after a refusal = %d, want 2", got)
	}
}

func TestCheckReadsWithoutWriting(t *testing.T) {
	rdb := testRedis(t)
	c := New(rdb, prefix(t), "send", 2*time.Second).WithClock(fixed(at1030))
	ctx := context.Background()
	if r, err := c.Check(ctx, "a@x", 2); err != nil || !r.Allowed || r.Used != 0 {
		t.Fatalf("check of an empty hour = %+v, %v", r, err)
	}
	if n, _ := rdb.Exists(ctx, c.hourOf("a@x", at1030).count).Result(); n != 0 {
		t.Fatal("Check created the count key")
	}
	_, _ = c.Add(ctx, "a@x", 2, 2)
	r, err := c.Check(ctx, "a@x", 2)
	if err != nil || r.Allowed || r.Used != 2 || !r.FirstRefusal {
		t.Fatalf("check at the limit = %+v, %v", r, err)
	}
	if got, _ := rdb.Get(ctx, c.hourOf("a@x", at1030).count).Int64(); got != 2 {
		t.Fatalf("Check changed the count to %d", got)
	}
}

// Two policyd instances with their own Redis clients on one Redis.
func TestTwoInstancesNeverAllowMoreThanTheLimit(t *testing.T) {
	rdb1 := testRedis(t)
	rdb2 := testRedis(t)
	p := prefix(t)
	a := New(rdb1, p, "send", 2*time.Second).WithClock(fixed(at1030))
	b := New(rdb2, p, "send", 2*time.Second).WithClock(fixed(at1030))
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
	got, err := rdb1.Get(context.Background(), a.hourOf("a@x", at1030).count).Int64()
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

func TestNewHourStartsAtZero(t *testing.T) {
	rdb := testRedis(t)
	now := time.Date(2026, 12, 24, 10, 59, 59, 0, time.UTC)
	c := New(rdb, prefix(t), "send", 2*time.Second).WithClock(func() time.Time { return now })
	ctx := context.Background()
	if r, _ := c.Add(ctx, "a@x", 3, 3); !r.Allowed {
		t.Fatalf("fill at 10:59:59 = %+v", r)
	}
	r, _ := c.Add(ctx, "a@x", 1, 3)
	if r.Allowed || !r.HourEnd.Equal(time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)) {
		t.Fatalf("at 10:59:59 = %+v; want refused, free at 11:00", r)
	}
	now = time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
	r, _ = c.Add(ctx, "a@x", 1, 3)
	if !r.Allowed || r.Used != 1 {
		t.Fatalf("at 11:00:00 = %+v; want allowed with used 1", r)
	}
	if k := c.hourOf("a@x", now).count; k[len(k)-10:] != "2026122411" {
		t.Fatalf("key %q does not end in the hour 2026122411", k)
	}
}

func TestEveryKeyHasALifetime(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	c := New(rdb, prefix(t), "send", 2*time.Second).WithClock(fixed(at1030))
	h := c.hourOf("a@x", at1030)
	_, _ = c.Add(ctx, "a@x", 1, 1)
	_, _ = c.Add(ctx, "a@x", 1, 1) // refused: DECRBY and the logged flag
	for _, k := range []string{h.count, h.logged} {
		d, err := rdb.PTTL(ctx, k).Result()
		if err != nil || d <= 0 || d > 30*time.Minute {
			t.Fatalf("PTTL %s = %v, %v; want the 30 minutes to 11:00", k, d, err)
		}
	}
}

// A pod that stops after the first command of the pipeline leaves the key
// that SET NX made: it holds 0 and expires. Only the first command is sent
// here, as a pod that died before INCRBY.
func TestPodStoppedBeforeIncrbyLeavesAnExpiringKey(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	c := New(rdb, prefix(t), "send", 2*time.Second).WithClock(fixed(at1030))
	h := c.hourOf("a@x", at1030)
	if err := rdb.SetArgs(ctx, h.count, 0, redis.SetArgs{Mode: "NX", TTL: ttl(at1030, h.end)}).Err(); err != nil {
		t.Fatal(err)
	}
	if d, _ := rdb.PTTL(ctx, h.count).Result(); d <= 0 {
		t.Fatalf("PTTL after the half pipeline = %v, want a lifetime", d)
	}
	r, err := c.Add(ctx, "a@x", 1, 5)
	if err != nil || !r.Allowed || r.Used != 1 {
		t.Fatalf("add after the half pipeline = %+v, %v", r, err)
	}
}

// The key of the hour expired between INCRBY and DECRBY: DECRBY must not
// make a key without a lifetime.
func TestDecrbyAfterExpiryKeepsALifetime(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	now := at1030
	c := New(rdb, prefix(t), "send", 2*time.Second).WithClock(func() time.Time { return now })
	h := c.hourOf("a@x", at1030)
	_, _ = c.Add(ctx, "a@x", 1, 1)
	// The next Add reads the clock twice: before INCRBY and before DECRBY.
	// Between them the key goes away, as at the end of its life.
	calls := 0
	c.WithClock(func() time.Time {
		calls++
		if calls == 2 {
			_ = rdb.Del(ctx, h.count).Err()
		}
		return now
	})
	r, err := c.Add(ctx, "a@x", 1, 1)
	if err != nil || r.Allowed {
		t.Fatalf("add over the limit = %+v, %v", r, err)
	}
	d, err := rdb.PTTL(ctx, h.count).Result()
	if err != nil || d <= 0 {
		t.Fatalf("PTTL after DECRBY on an expired key = %v, %v; want a lifetime", d, err)
	}
}

// The lifetime is relative to this pod's clock: a pod whose clock is far
// from the Redis clock still writes keys that live to the end of its hour.
func TestLifetimeDoesNotDependOnTheRedisClock(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	past := time.Date(2020, 1, 1, 10, 59, 0, 0, time.UTC)
	c := New(rdb, prefix(t), "send", 2*time.Second).WithClock(fixed(past))
	if r, err := c.Add(ctx, "a@x", 1, 5); err != nil || !r.Allowed {
		t.Fatalf("add = %+v, %v", r, err)
	}
	d, err := rdb.PTTL(ctx, c.hourOf("a@x", past).count).Result()
	if err != nil || d <= 59*time.Second || d > time.Minute {
		t.Fatalf("PTTL = %v, %v; want the one minute to 11:00 of the pod", d, err)
	}
}

// Two pods whose clocks are 2 s apart send for one mailbox across 11:00, one
// message each a second. Each addition lands in exactly one hour key, so
// the sum of the two keys is what was sent: nothing is lost and nothing is
// counted twice. The new hour differs from the true count only by what the
// pods sent inside the 2 s of skew: the fast pod moves into it early, the
// slow pod stays in the old one late.
func TestClockSkewAtTheHourMovesCountsOnlyWithinTheSkew(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	p := prefix(t)
	const skew = 2 * time.Second
	boundary := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
	truth := boundary.Add(-4 * time.Second)
	// The true time is between the two clocks: one pod is 1 s ahead, the other 1 s behind.
	fast := New(rdb, p, "send", 2*time.Second).WithClock(func() time.Time { return truth.Add(skew / 2) })
	slow := New(rdb, p, "send", 2*time.Second).WithClock(func() time.Time { return truth.Add(-skew / 2) })
	var sent, trueNew, fastEarly, slowLate int64
	for i := 0; i < 8; i++ { // 10:59:56 to 11:00:03 by the true clock
		for _, c := range []*Counter{fast, slow} {
			if r, err := c.Add(ctx, "a@x", 1, 1000); err != nil || !r.Allowed {
				t.Fatalf("add = %+v, %v", r, err)
			}
			sent++
		}
		if !truth.Before(boundary) {
			trueNew += 2
		}
		if truth.Before(boundary) && !truth.Add(skew/2).Before(boundary) {
			fastEarly++
		}
		if !truth.Before(boundary) && truth.Add(-skew/2).Before(boundary) {
			slowLate++
		}
		truth = truth.Add(time.Second)
	}
	old, _ := rdb.Get(ctx, p+"send:a@x:2026122410").Int64()
	cur, _ := rdb.Get(ctx, p+"send:a@x:2026122411").Int64()
	if old+cur != sent {
		t.Fatalf("old %d + new %d = %d, sent %d: a count was lost or doubled", old, cur, old+cur, sent)
	}
	if cur != trueNew+fastEarly-slowLate {
		t.Fatalf("new hour %d, want true %d + %d early (fast) - %d late (slow)", cur, trueNew, fastEarly, slowLate)
	}
	// One message a second for each pod: together they move at most what
	// they send in the 2 s of skew.
	if fastEarly == 0 || slowLate == 0 || fastEarly+slowLate > 2 {
		t.Fatalf("moved %d early and %d late, more than the 2 s of skew allows", fastEarly, slowLate)
	}
}

func TestRedisDownIsAnError(t *testing.T) {
	rdb, err := NewClient(ClientOptions{Addr: "redis://127.0.0.1:1/0", OpTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()
	c := New(rdb, "test:", "send", 200*time.Millisecond)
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

func TestTTLAtTheEndOfTheHour(t *testing.T) {
	end := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
	if d := ttl(end.Add(-time.Microsecond), end); d != time.Millisecond {
		t.Fatalf("ttl a microsecond before the end = %v, want 1ms", d)
	}
	if d := ttl(end.Add(-time.Minute), end); d != time.Minute {
		t.Fatalf("ttl a minute before the end = %v", d)
	}
}

// Peek reads the count of the current hour and changes nothing; Reset
// deletes that one key and nothing else.
func TestPeekAndReset(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	p := prefix(t)
	now := time.Date(2026, 12, 24, 10, 30, 0, 0, time.UTC)
	c := New(rdb, p, "send", 2*time.Second).WithClock(func() time.Time { return now })
	if u, err := c.Peek(ctx, "a@b"); err != nil || u.Used != 0 || u.Key != p+"send:a@b:2026122410" || !u.HourEnd.Equal(now.Truncate(time.Hour).Add(time.Hour)) {
		t.Fatalf("peek of nothing = %+v, %v", u, err)
	}
	if _, err := c.Add(ctx, "a@b", 3, 10); err != nil {
		t.Fatal(err)
	}
	earlier := p + "send:a@b:2026122409"
	_ = rdb.Set(ctx, earlier, 7, time.Hour).Err()
	defer rdb.Del(ctx, earlier)
	if u, _ := c.Peek(ctx, "a@b"); u.Used != 3 {
		t.Fatalf("peek = %+v, want 3", u)
	}
	if u, _ := c.Peek(ctx, "a@b"); u.Used != 3 {
		t.Fatalf("a second peek = %+v: peek must not change the count", u)
	}
	u, existed, err := c.Reset(ctx, "a@b")
	if err != nil || !existed || u.Key != p+"send:a@b:2026122410" {
		t.Fatalf("reset = %+v %v %v", u, existed, err)
	}
	if n, _ := rdb.Exists(ctx, u.Key).Result(); n != 0 {
		t.Fatal("the key of the hour is still there")
	}
	if v, _ := rdb.Get(ctx, earlier).Int(); v != 7 {
		t.Fatalf("the earlier hour = %d, want 7 kept", v)
	}
	if _, existed, _ := c.Reset(ctx, "a@b"); existed {
		t.Fatal("a second reset found a key")
	}
	down := New(redisDown(t), p, "send", 200*time.Millisecond)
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
