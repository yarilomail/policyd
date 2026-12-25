package limits

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeSource struct {
	mu    sync.Mutex
	rows  map[string]Row
	err   error
	calls int
	block chan struct{} // when set, each query waits for it
}

func (f *fakeSource) Lookup(_ context.Context, addr string) (Row, error) {
	f.mu.Lock()
	f.calls++
	b := f.block
	f.mu.Unlock()
	if b != nil {
		<-b
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rows[addr], f.err
}

func (f *fakeSource) set(rows map[string]Row, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows, f.err = rows, err
}

func set(n int64) Value { return Value{N: n, Set: true} }

func TestNoDatabaseGivesTheGlobalLimit(t *testing.T) {
	d := NewResolver(nil, 300, 1000, time.Minute).Send(context.Background(), "a@b.c")
	if !d.Enabled || d.Limit != 300 || d.Level != LevelGlobal || d.Err != nil {
		t.Fatalf("decision = %+v", d)
	}
}

func TestCascade(t *testing.T) {
	src := &fakeSource{rows: map[string]Row{
		"m@d": {Enabled: set(1), SendMailbox: set(10), SendDomain: set(20)},
		"d@d": {Enabled: set(1), SendDomain: set(20), ReceiveMailbox: set(5)},
		"g@d": {Enabled: set(1), ReceiveDomain: set(7)},
		"o@d": {Enabled: set(0), SendMailbox: set(10)},
		"n@d": {SendDomain: set(0)},
	}}
	r := NewResolver(src, 300, 1000, 0)
	for _, tc := range []struct {
		addr    string
		enabled bool
		limit   int64
		level   string
	}{
		{"m@d", true, 10, LevelMailbox},
		{"d@d", true, 20, LevelDomain},
		{"g@d", true, 300, LevelGlobal}, // receive limits do not count for sending
		{"o@d", false, 10, LevelMailbox},
		{"n@d", true, 0, LevelDomain}, // no limits_enabled: enabled; domain 0: no limit
	} {
		if d := r.Send(context.Background(), tc.addr); d.Enabled != tc.enabled || d.Limit != tc.limit || d.Level != tc.level {
			t.Errorf("%s = %+v, want %v %d %s", tc.addr, d, tc.enabled, tc.limit, tc.level)
		}
	}
	src.err = errors.New("down")
	if d := r.Send(context.Background(), "m@d"); d.Err == nil || !d.Enabled || d.Limit != 300 || d.Level != LevelGlobal {
		t.Errorf("query error = %+v, want the global limit", d)
	}
}

func TestCacheKeepsEachAddressForTheTTL(t *testing.T) {
	src := &fakeSource{rows: map[string]Row{"a@d": {SendMailbox: set(10)}}}
	r := NewResolver(src, 300, 1000, time.Minute)
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	r.c.now = func() time.Time { return now }

	if d := r.Send(context.Background(), "a@d"); d.Cached || d.Limit != 10 {
		t.Fatalf("first = %+v", d)
	}
	src.rows["a@d"] = Row{SendMailbox: set(99)}
	now = now.Add(59 * time.Second)
	if d := r.Send(context.Background(), "a@d"); !d.Cached || d.Limit != 10 || src.calls != 1 {
		t.Fatalf("inside the ttl = %+v, %d queries", d, src.calls)
	}
	now = now.Add(time.Second)
	if d := r.Send(context.Background(), "a@d"); d.Cached || d.Limit != 99 || src.calls != 2 {
		t.Fatalf("after the ttl = %+v, %d queries: a changed limit applies", d, src.calls)
	}

	// A failed query is kept too: one query for each address in the ttl.
	src.err = errors.New("down")
	_ = r.Send(context.Background(), "b@d")
	if d := r.Send(context.Background(), "b@d"); !d.Cached || d.Limit != 300 || src.calls != 3 {
		t.Fatalf("cached failure = %+v, %d queries", d, src.calls)
	}

	// The sweep removes expired entries without a good answer only: the
	// failed b@d goes, the good a@d stays, c@d is new.
	now = now.Add(3 * time.Minute)
	_ = r.Send(context.Background(), "c@d")
	a, b, n := r.c.has("a@d"), r.c.has("b@d"), r.c.size()
	if !a || b || n != 2 {
		t.Fatalf("cache: a@d %v, b@d %v, %d entries; want a@d and c@d", a, b, n)
	}
}

func TestNoCacheQueriesEveryTime(t *testing.T) {
	src := &fakeSource{}
	r := NewResolver(src, 300, 1000, 0)
	for i := 0; i < 3; i++ {
		if d := r.Send(context.Background(), "a@d"); d.Cached {
			t.Fatal("cached with sql_cache_ttl 0")
		}
	}
	if src.calls != 3 {
		t.Fatalf("%d queries, want 3", src.calls)
	}
}

// failingAfterAnswers answers own@d (limit 10) and off@d (limits_enabled 0)
// once, then the database fails one ttl later (owner, 2026-12-24: a failed
// refresh does not replace a good answer).
func failingAfterAnswers(t *testing.T) (*Resolver, *fakeSource, *time.Time) {
	t.Helper()
	src := &fakeSource{rows: map[string]Row{
		"own@d": {Enabled: set(1), SendMailbox: set(10)},
		"off@d": {Enabled: set(0)},
	}}
	r := NewResolver(src, 300, 1000, time.Minute)
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	r.c.now = func() time.Time { return now }
	_ = r.Send(context.Background(), "own@d")
	_ = r.Send(context.Background(), "off@d")
	now = now.Add(time.Minute)
	src.set(src.rows, errors.New("down"))
	return r, src, &now
}

func TestFailureKeepsTheOwnLimit(t *testing.T) {
	r, src, now := failingAfterAnswers(t)
	if d := r.Send(context.Background(), "own@d"); d.Err == nil || d.Cached || d.Limit != 10 || d.Level != LevelMailbox {
		t.Fatalf("own limit during the failure = %+v, want 10 at the mailbox level and the error", d)
	}
	// The next try comes after the ttl, not before.
	calls := src.calls
	*now = now.Add(59 * time.Second)
	if d := r.Send(context.Background(), "own@d"); d.Limit != 10 || src.calls != calls {
		t.Fatalf("inside the ttl = %+v, %d new queries", d, src.calls-calls)
	}
	*now = now.Add(time.Second)
	if d := r.Send(context.Background(), "own@d"); d.Limit != 10 || src.calls != calls+1 {
		t.Fatalf("after the ttl = %+v, %d new queries, want one try", d, src.calls-calls)
	}
	// Three ttl of failure: the sweep keeps the kept answer.
	*now = now.Add(3 * time.Minute)
	_ = r.Send(context.Background(), "other@d")
	if d := r.Send(context.Background(), "own@d"); d.Limit != 10 || d.Level != LevelMailbox {
		t.Fatalf("after the sweep = %+v, want the kept answer", d)
	}
}

func TestFailureKeepsAMailboxOutsideTheLimits(t *testing.T) {
	r, _, _ := failingAfterAnswers(t)
	if d := r.Send(context.Background(), "off@d"); d.Err == nil || d.Enabled {
		t.Fatalf("limits_enabled 0 during the failure = %+v, want outside the limits", d)
	}
}

func TestFailureGivesANewAddressTheGlobalLimit(t *testing.T) {
	r, src, now := failingAfterAnswers(t)
	if d := r.Send(context.Background(), "new@d"); d.Err == nil || d.Limit != 300 || d.Level != LevelGlobal {
		t.Fatalf("new address during the failure = %+v, want the global limit", d)
	}
	// In the same failure the address with an answer keeps its own limit:
	// only the address without one falls back.
	if d := r.Send(context.Background(), "own@d"); d.Limit != 10 {
		t.Fatalf("known address in the same failure = %+v, want 10", d)
	}
	calls := src.calls
	*now = now.Add(30 * time.Second)
	if d := r.Send(context.Background(), "new@d"); d.Limit != 300 || src.calls != calls {
		t.Fatalf("inside the ttl = %+v, %d new queries", d, src.calls-calls)
	}
}

func TestRecoveryTakesTheChangedLimit(t *testing.T) {
	r, src, now := failingAfterAnswers(t)
	if d := r.Send(context.Background(), "own@d"); d.Limit != 10 {
		t.Fatalf("during the failure = %+v, want the kept limit 10", d)
	}
	*now = now.Add(time.Minute)
	src.set(map[string]Row{"own@d": {Enabled: set(1), SendMailbox: set(25)}}, nil)
	if d := r.Send(context.Background(), "own@d"); d.Err != nil || d.Limit != 25 {
		t.Fatalf("after the recovery = %+v, want the changed limit 25", d)
	}
}

// A good answer is not removed by time (reviewer, 2026-12-24): a mailbox
// seen once, ten ttl ago, keeps its own limit, or stays outside the limits,
// while the database fails.
func TestGoodAnswerOutlivesTheSweep(t *testing.T) {
	r, _, now := failingAfterAnswers(t)
	*now = now.Add(10 * time.Minute)
	_ = r.Send(context.Background(), "other@d") // a sweep runs
	*now = now.Add(time.Minute)
	_ = r.Send(context.Background(), "other2@d") // and another
	if d := r.Send(context.Background(), "own@d"); d.Limit != 10 || d.Level != LevelMailbox {
		t.Errorf("own limit ten ttl later, database down = %+v, want 10", d)
	}
	if d := r.Send(context.Background(), "off@d"); d.Enabled {
		t.Errorf("limits_enabled 0 ten ttl later, database down = %+v, want outside the limits", d)
	}
}

// Many requests for one address at once make one query; the others wait
// for its result.
func TestOneQueryForAnAddressAtATime(t *testing.T) {
	src := &fakeSource{rows: map[string]Row{"a@d": {SendMailbox: set(10)}}, block: make(chan struct{})}
	r := NewResolver(src, 300, 1000, time.Minute)
	const n = 20
	var wg sync.WaitGroup
	got := make([]Decision, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); got[i] = r.Send(context.Background(), "a@d") }(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		running := r.c.running() == 1
		if running || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	close(src.block)
	wg.Wait()
	if src.calls != 1 {
		t.Fatalf("%d queries for one address, want 1", src.calls)
	}
	misses := 0
	for _, d := range got {
		if d.Limit != 10 {
			t.Fatalf("decision = %+v, want 10", d)
		}
		if !d.Cached {
			misses++
		}
	}
	if misses != 1 {
		t.Fatalf("%d requests report a query of their own, want 1", misses)
	}
}

// A request that cannot wait for the query of another one takes what the
// cache had: the good answer, or the global limit.
func TestWaiterThatCannotWait(t *testing.T) {
	src := &fakeSource{rows: map[string]Row{"a@d": {SendMailbox: set(10)}, "b@d": {SendMailbox: set(20)}}}
	r := NewResolver(src, 300, 1000, time.Minute)
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	r.c.now = func() time.Time { return now }
	_ = r.Send(context.Background(), "a@d")
	now = now.Add(time.Minute)
	block := make(chan struct{})
	src.mu.Lock()
	src.block = block
	src.mu.Unlock()
	var wg sync.WaitGroup
	for _, a := range []string{"a@d", "b@d"} {
		wg.Add(1)
		go func(a string) { defer wg.Done(); _ = r.Send(context.Background(), a) }(a)
	}
	for {
		n := r.c.running()
		if n == 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if d := r.Send(ctx, "a@d"); d.Limit != 10 || !d.Cached || d.Err == nil {
		t.Errorf("waiter with a known answer = %+v, want 10", d)
	}
	if d := r.Send(ctx, "b@d"); d.Limit != 300 || !d.Cached {
		t.Errorf("waiter without an answer = %+v, want the global limit", d)
	}
	close(block)
	wg.Wait()
}

// A block and its removal take effect within sql_cache_ttl; while the
// database does not answer, the last known row keeps the mailbox blocked.
func TestBlockFollowsTheCachedRow(t *testing.T) {
	src := &fakeSource{rows: map[string]Row{"b@d": {Enabled: set(1)}}}
	r := NewResolver(src, 300, 1000, time.Minute)
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	r.c.now = func() time.Time { return now }
	step := func(name string, d time.Duration, rows map[string]Row, err error, want bool) {
		t.Helper()
		now = now.Add(d)
		src.set(rows, err)
		if got := r.Send(context.Background(), "b@d").Blocked; got != want {
			t.Fatalf("%s: blocked %v, want %v", name, got, want)
		}
	}
	blocked := map[string]Row{"b@d": {Enabled: set(1), SendBlocked: set(1)}}
	open := map[string]Row{"b@d": {Enabled: set(1)}}
	step("first answer", 0, open, nil, false)
	step("blocked inside the ttl", 30*time.Second, blocked, nil, false)
	step("blocked after the ttl", 30*time.Second, blocked, nil, true)
	step("database down", time.Minute, nil, errors.New("down"), true)
	step("still down", 3*time.Minute, nil, errors.New("down"), true)
	step("unblocked, back", time.Minute, open, nil, false)
}
